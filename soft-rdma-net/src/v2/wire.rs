//! One ordered request stream and one ordered reply stream per QP. The PSN of
//! fragment i is start + i. A SACK acknowledges all PSNs below start + i plus
//! the set bits relative to i. A new message never reuses an earlier PSN.
use super::*;
use metrics::Flow;
use std::{collections::VecDeque, rc::Rc};

// Independent request/reply pairs reserve a disjoint PSN range in each
// direction. A 4 MiB transfer with its header needs at most 3496
// fragments. Short errors and late replies never shift later messages.
const STRIDE: u64 = 4096;
// A replacement will follow in this slot. Its new start PSN, not just
// its repeating ring index, identifies the next message.
const MORE: u8 = 0x80;
const _: () = assert!((MAX_INFLIGHT_BYTES + 21).div_ceil(CHUNK) <= STRIDE as usize);
const HEADER: usize = 40;
pub(super) const CHUNK: usize = 1200;
const WINDOW: usize = 12;
// A singleton stream can acknowledge consecutive fragments in pairs even
// at the congestion floor. Multiple active messages share that same floor.
const _: () = assert!(congestion::FLOOR >= 2);
pub(super) const RTO_MS: u64 = 8;
pub(super) const RETRIES: u8 = 8;
pub(super) const PACKET: usize = HEADER + CHUNK;

#[derive(Clone, Copy, Debug)]
pub(super) struct Frame {
    pub reply: bool,
    pub ack: bool,
    pub width: u8,
    pub more: bool,
    pub index: u8,
    pub epoch: u64,
    pub qp: u32,
    pub start: u64,
    pub len: usize,
    pub i: usize,
    pub mask: u16,
}

fn crc(p: &[u8]) -> u32 {
    let mut c = crc32fast::Hasher::new();
    c.update(&p[..36]);
    c.update(&p[HEADER..]);
    c.finalize()
}

impl Frame {
    pub fn decode(p: &[u8]) -> Option<(Self, &[u8])> {
        if !(HEADER..=PACKET).contains(&p.len())
            || &p[..4] != b"SRD2"
            || p[4] > 1
            || p[5] > 1
            || (p[6] & !MORE) as usize > MAX_INFLIGHT
            || p[6] == MORE
            || p[7] >= (p[6] & !MORE).max(1)
        {
            return None;
        }
        let word = |i: usize| u32::from_be_bytes(p[i..i + 4].try_into().unwrap());
        if crc(p) != word(36) {
            return None;
        }
        let f = Self {
            reply: p[4] != 0,
            ack: p[5] != 0,
            width: p[6] & !MORE,
            more: p[6] & MORE != 0,
            index: p[7],
            epoch: u64::from_be_bytes(p[8..16].try_into().unwrap()),
            qp: word(16),
            start: u64::from_be_bytes(p[20..28].try_into().unwrap()),
            len: word(28) as usize,
            i: u16::from_be_bytes([p[32], p[33]]) as usize,
            mask: u16::from_be_bytes([p[34], p[35]]),
        };
        let count = f.len.div_ceil(CHUNK);
        if f.width != 0
            && (matches!(f.qp, 0 | HEART)
                || f.len > MAX_INFLIGHT_BYTES + 21
                || f.start
                    .checked_sub(u64::from(f.index) * STRIDE)?
                    .checked_add(u64::from(f.width) * STRIDE)
                    .is_none())
        {
            return None;
        }
        if f.epoch == 0
            || !(1..=MAX_TRANSFER + 64).contains(&f.len)
            || f.start.checked_add(count as u64).is_none()
        {
            return None;
        }
        if f.ack {
            if f.i > count
                || p.len() != HEADER
                || f.mask >> WINDOW.min(count - f.i) != 0
                || f.mask & 1 != 0
            {
                return None;
            }
        } else if f.mask != 0
            || f.i >= count
            || p.len() != HEADER + (f.len - f.i * CHUNK).min(CHUNK)
        {
            return None;
        }
        Some((f, &p[HEADER..]))
    }
    fn ack_all(self, io: &mut dyn Transport, stats: &mut Stats, flow: &Flow) -> io::Result<()> {
        Self {
            reply: !self.reply,
            ack: true,
            i: self.len.div_ceil(CHUNK),
            mask: 0,
            ..self
        }
        .send(io, &[], stats, flow)
    }
    fn send(
        self,
        io: &mut dyn Transport,
        data: &[u8],
        stats: &mut Stats,
        flow: &Flow,
    ) -> io::Result<()> {
        let mut bytes = [0u8; PACKET];
        let p = &mut bytes[..HEADER + data.len()];
        p[..4].copy_from_slice(b"SRD2");
        p[4] = self.reply as u8;
        p[5] = self.ack as u8;
        p[6] = self.width | if self.more { MORE } else { 0 };
        p[7] = self.index;
        p[8..16].copy_from_slice(&self.epoch.to_be_bytes());
        p[16..20].copy_from_slice(&self.qp.to_be_bytes());
        p[20..28].copy_from_slice(&self.start.to_be_bytes());
        p[28..32].copy_from_slice(&(self.len as u32).to_be_bytes());
        p[32..34].copy_from_slice(&(self.i as u16).to_be_bytes());
        p[34..36].copy_from_slice(&self.mask.to_be_bytes());
        p[HEADER..].copy_from_slice(data);
        let check = crc(p);
        p[36..40].copy_from_slice(&check.to_be_bytes());
        io.transmit(p)?;
        flow.send(p.len());
        stats.sent += 1;
        Ok(())
    }
}

struct Slot {
    ordinal: u64,
    sent: Instant,
    replayed: bool,
    deadline: Instant,
    attempts: u8,
    received: bool,
}

impl Slot {
    fn due(&self, flow: &Flow) -> Instant {
        if self.attempts == 1
            && !self.replayed
            && let Some(after) = flow.early_retry(self.ordinal)
        {
            self.deadline.min(self.sent + after)
        } else {
            self.deadline
        }
    }
}

struct Flight {
    flow: Rc<Flow>,
    header: Frame,
    payload: Vec<u8>,
    base: usize,
    slots: VecDeque<Slot>,
}

impl Drop for Flight {
    fn drop(&mut self) {
        // An implicit ACK, superseded reply or aborted session releases all
        // remaining unsacked slots exactly once.
        self.flow
            .release(self.slots.iter().filter(|s| !s.received).count());
    }
}

impl Flight {
    fn credit(&self) -> usize {
        let limit = if self.base == 0 && self.slots.is_empty() {
            // Share the initial burst. Later a lone large message can use
            // credits vacated by smaller siblings.
            WINDOW.min(MAX_INFLIGHT / self.header.width.max(1) as usize)
        } else {
            WINDOW
        };
        limit
            .min(self.slots.len() + self.flow.available())
            .min(self.header.len.div_ceil(CHUNK) - self.base)
    }

    fn implicit_ack(&self) {
        if let Some(s) = self.slots.iter().rev().find(|s| !s.received)
            && s.attempts == 1
            && !s.replayed
        {
            self.flow.delivered(s.ordinal, s.sent.elapsed());
        }
    }

    fn progress(
        &mut self,
        now: Instant,
        io: &mut dyn Transport,
        stats: &mut Stats,
        wait: &mut Duration,
    ) -> io::Result<()> {
        // One clock sample for all slots of a QP. Only a newly opened
        // credit or an expired timer needs a send attempt.
        if self.slots.len() < self.credit()
            || self
                .slots
                .iter()
                .any(|s| !s.received && s.due(&self.flow) <= now)
        {
            self.send_window(io, stats)?;
        }
        for s in &self.slots {
            if !s.received {
                *wait = (*wait).min(s.due(&self.flow).saturating_duration_since(now));
            }
        }
        Ok(())
    }

    fn send_window(&mut self, io: &mut dyn Transport, stats: &mut Stats) -> io::Result<()> {
        let now = Instant::now();
        let limit = self.credit().max(self.slots.len());
        self.flow.reserve(limit - self.slots.len());
        self.slots.resize_with(limit, || Slot {
            ordinal: 0,
            sent: now,
            replayed: false,
            deadline: now,
            attempts: 0,
            received: false,
        });
        stats.peak_window = stats.peak_window.max(limit);
        for (j, slot) in self.slots.iter_mut().enumerate() {
            if slot.received || slot.due(&self.flow) > now {
                continue;
            }
            if slot.attempts > RETRIES {
                return Err(Error::new(
                    ErrorKind::TimedOut,
                    "SRD2 retry budget exhausted",
                ));
            }
            let i = self.base + j;
            let start = i * CHUNK;
            let data = &self.payload[start..(start + CHUNK).min(self.payload.len())];
            let frame = Frame { i, ..self.header };
            if slot.attempts == 0 {
                slot.ordinal = self.flow.next_ordinal();
            }
            slot.sent = Instant::now();
            frame.send(io, data, stats, &self.flow)?;
            if slot.attempts != 0 {
                self.flow.retransmit(slot.sent < slot.deadline);
                stats.retransmits += 1;
            }
            let rto = (RTO_MS << slot.attempts).min(512);
            stats.max_rto_ms = stats.max_rto_ms.max(rto);
            slot.deadline = Instant::now() + Duration::from_millis(rto);
            slot.attempts += 1;
        }
        Ok(())
    }
    fn acknowledge(&mut self, f: Frame, stats: &mut Stats) {
        if f.start != self.header.start
            || f.len != self.header.len
            || f.i > self.base + self.slots.len()
        {
            return;
        }
        let mut sample = None;
        let mut released = 0;
        for (j, slot) in self.slots.iter_mut().enumerate() {
            if slot.received {
                continue;
            }
            let i = self.base + j;
            if i >= f.i {
                if i - f.i >= WINDOW || f.mask & (1 << (i - f.i)) == 0 {
                    continue;
                }
                self.flow.sack_hit();
                stats.sack_hits += 1;
            }
            slot.received = true;
            released += 1;
            // One sample per ACK, preferring the most recently sent newly
            // confirmed fragment. Never sample a retransmission.
            if slot.attempts == 1 && !slot.replayed {
                sample = Some((slot.ordinal, slot.sent));
            }
        }
        self.flow.release(released);
        if let Some((ordinal, sent)) = sample {
            self.flow.delivered(ordinal, sent.elapsed());
        }
        while self.slots.pop_front_if(|s| s.received).is_some() {
            self.base += 1;
        }
    }
}

struct Message {
    seq: u64,
    wire: Lane,
    sent: Instant,
    ready: Option<Vec<u8>>,
}

struct Inflight {
    // Oldest gap timer. A long-running stream has no whole-stream deadline.
    since: Instant,
    tx_first: u64,
    rx_first: u64,
    ordered: u64,
    reserved: u64,
    messages: Vec<Message>,
    queued: std::vec::IntoIter<client::Prepared>,
    // A nonempty hint proves that every active packet was sent completely,
    // and no retry can expire before this instant. Adaptive ACK processing
    // invalidates the hint. Waiting credits and segmented sends disable it.
    short_deadline: Option<Instant>,
}

impl Inflight {
    fn done(&self) -> bool {
        self.ordered == self.reserved
    }

    fn init(&mut self, seq: u64) {
        let width = self.messages.len() as u64;
        let index = (seq % width) as usize;
        // The checked reservation covers both directions and this offset.
        let offset = seq * STRIDE;
        let flow = self.messages[index].wire.flow.clone();
        self.messages[index] = Message {
            seq,
            wire: Lane {
                width: width as u8,
                index: index as u8,
                tx_psn: self.tx_first + offset,
                rx_psn: self.rx_first + offset,
                ..Lane::new(flow)
            },
            sent: Instant::now(),
            ready: None,
        };
    }

    fn note_start(&mut self, index: usize) {
        if let Some(deadline) = self.short_deadline {
            self.short_deadline = self.messages[index]
                .wire
                .tx
                .as_ref()
                .filter(|tx| tx.header.len <= CHUNK)
                .and_then(|tx| tx.slots.front())
                .map(|s| deadline.min(s.deadline));
        }
    }

    fn issue_one(
        &mut self,
        epoch: u64,
        qp: u32,
        seq: u64,
        io: &mut dyn Transport,
        stats: &mut Stats,
    ) -> io::Result<()> {
        let width = self.messages.len();
        let index = (seq % width as u64) as usize;
        let bytes = self.queued.next().ok_or(ErrorKind::InvalidData)?.encode();
        if seq >= width as u64 {
            self.init(seq);
            stats.credit_refills += 1;
        }
        let m = &mut self.messages[index];
        m.wire.more = self.queued.len() >= width;
        m.sent = Instant::now();
        m.wire.start(epoch, qp, false, bytes, io, stats)?;
        self.note_start(index);
        stats.inflight_requests += 1;
        stats.peak_inflight = stats.peak_inflight.max(index + 1);
        Ok(())
    }
}

pub(super) struct Lane {
    flow: Rc<Flow>,
    cached_atomics: u64,
    width: u8,
    more: bool,
    index: u8,
    // Only a QP's root lane owns a window. Its message slots reuse the
    // fragment engine and never allocate a second window or another QP.
    inflight: Option<Box<Inflight>>,
    tx_psn: u64,
    rx_psn: u64,
    // Last completed (QP, request start PSN). The matching reply remains
    // immutable in tx until acknowledged or superseded by a newer request.
    replay_start: Option<u64>,
    tx: Option<Flight>,
    rx: Vec<u8>,
    base: usize,
    mask: u16,
    partial_since: Option<Instant>,
}

#[cfg(test)]
impl Default for Lane {
    fn default() -> Self {
        Self::new(Observer::default().open(1, Config::default()))
    }
}

impl Lane {
    pub fn new(flow: Rc<Flow>) -> Self {
        Self {
            flow,
            cached_atomics: 0,
            width: 0,
            more: false,
            index: 0,
            inflight: None,
            tx_psn: 0,
            rx_psn: 0,
            replay_start: None,
            tx: None,
            rx: Vec::new(),
            base: 0,
            mask: 0,
            partial_since: None,
        }
    }

    fn reserve(&mut self, width: u8) -> io::Result<&mut Inflight> {
        if !(1..=MAX_INFLIGHT as u8).contains(&width)
            || self.width != 0
            || !self.rx.is_empty()
            || self.inflight.as_ref().is_some_and(|w| !w.done())
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        let tx_first = self.tx_psn;
        let rx_first = self.rx_psn;
        let space = u64::from(width) * STRIDE;
        let tx_end = tx_first.checked_add(space).ok_or(ErrorKind::InvalidData)?;
        let rx_end = rx_first.checked_add(space).ok_or(ErrorKind::InvalidData)?;
        let since = Instant::now();
        let messages = (0..width)
            .map(|index| {
                let offset = u64::from(index) * STRIDE;
                Message {
                    seq: index as u64,
                    wire: Lane {
                        width,
                        index,
                        tx_psn: tx_first + offset,
                        rx_psn: rx_first + offset,
                        ..Lane::new(self.flow.clone())
                    },
                    sent: since,
                    ready: None,
                }
            })
            .collect();
        self.tx_psn = tx_end;
        self.rx_psn = rx_end;
        self.replay_start = None;
        self.tx = None;
        Ok(self.inflight.insert(Box::new(Inflight {
            since,
            tx_first,
            rx_first,
            ordered: 0,
            reserved: u64::from(width),
            messages,
            queued: Vec::new().into_iter(),
            short_deadline: Some(since + Duration::from_millis(RTO_MS)),
        })))
    }
    /// Issue one first transmission per message before the receive loop runs.
    pub fn issue(
        &mut self,
        epoch: u64,
        qp: u32,
        records: Vec<client::Prepared>,
        depth: usize,
        io: &mut dyn Transport,
        stats: &mut Stats,
    ) -> io::Result<()> {
        let width = depth.min(records.len());
        let w = self.reserve(u8::try_from(width).map_err(|_| ErrorKind::InvalidInput)?)?;
        w.queued = records.into_iter();
        for seq in 0..width {
            w.issue_one(epoch, qp, seq as u64, io, stats)?;
        }
        stats.inflight_windows += 1;
        Ok(())
    }

    /// Recycle only the slot whose ordered result was returned. Younger
    /// messages keep their original ACK state, deadlines and reply images.
    pub fn refill(
        &mut self,
        epoch: u64,
        qp: u32,
        index: usize,
        io: &mut dyn Transport,
        stats: &mut Stats,
    ) -> io::Result<()> {
        let w = self.inflight.as_mut().ok_or(ErrorKind::InvalidData)?;
        let m = &w.messages[index];
        if m.wire.more {
            let seq = m.seq + w.messages.len() as u64;
            w.issue_one(epoch, qp, seq, io, stats)?;
        }
        Ok(())
    }

    /// Route by the original QP and checked message PSN. Reassembly,
    /// SACK state, deadlines and the cached response are per slot.
    pub fn accept_inflight(
        &mut self,
        f: Frame,
        payload: &[u8],
        io: &mut dyn Transport,
        stats: &mut Stats,
    ) -> io::Result<()> {
        debug_assert_ne!(f.width, 0);
        self.flow.receive(HEADER + payload.len(), f.mask != 0);
        if !f.reply && !f.ack && f.start - u64::from(f.index) * STRIDE == self.rx_psn {
            if !self.rx.is_empty()
                || self.inflight.as_ref().is_some_and(|w| !w.done())
                || f.i >= WINDOW
            {
                return Ok(());
            }
            self.reserve(f.width)?;
            stats.inflight_windows += 1;
        }
        let old_end = self.inflight.as_ref().map_or(self.rx_psn, |w| w.rx_first);
        if !f.ack && f.start + f.len.div_ceil(CHUNK) as u64 <= old_end {
            stats.duplicates += 1;
            f.ack_all(io, stats, &self.flow)?;
            return Ok(());
        }
        let Some(w) = self.inflight.as_mut() else {
            return Ok(());
        };
        let width = w.messages.len() as u64;
        if u64::from(f.width) != width {
            return Ok(());
        }
        let origin = if f.ack { w.tx_first } else { w.rx_first };
        let Some(offset) = f.start.checked_sub(origin) else {
            return Ok(());
        };
        let seq = offset / STRIDE;
        if !offset.is_multiple_of(STRIDE) || seq >= w.reserved || seq % width != u64::from(f.index)
        {
            return Ok(());
        }
        let index = f.index as usize;
        let prev = w.messages[index].seq;
        if seq < prev {
            if !f.ack {
                stats.duplicates += 1;
                f.ack_all(io, stats, &self.flow)?;
            }
            return Ok(());
        }
        if seq > prev {
            // A matching newer request is an implicit ACK for that one
            // cached reply. A different slot cannot evict the cache.
            if f.ack
                || f.reply
                || !w.messages[index].wire.more
                || prev >= w.ordered
                || seq != prev + width
                || f.i >= WINDOW
            {
                return Ok(());
            }
            if f.i == 0
                && let Some(old) = &w.messages[index].wire.tx
                && old.header.reply
                && old.header.len <= CHUNK
            {
                old.implicit_ack();
            }
            w.init(seq);
            stats.credit_refills += 1;
        }
        // New ACK evidence can advance another message's repair deadline.
        if self.flow.adaptive() {
            w.short_deadline = None;
        }
        let m = &mut w.messages[index];
        if !f.ack && !f.reply && m.wire.rx.is_empty() && m.ready.is_none() && seq >= w.ordered {
            m.wire.more = f.more;
        }
        if m.wire.more != f.more {
            return Ok(());
        }
        // The next request in this slot is a reliable ACK for its reply.
        // Only fuse the two when the ordered head can be refilled at once.
        // Final slots, gaps, retransmitted images and segmented traffic keep
        // their ordinary ACK and selective repair paths.
        let refill_ack = f.reply
            && !f.ack
            && f.more
            && seq == w.ordered
            && f.len <= CHUNK
            && w.queued
                .as_slice()
                .first()
                .is_some_and(client::Prepared::fits_one_fragment);
        if let Some(bytes) = m.wire.accept_with(f, payload, io, stats, refill_ack)? {
            if seq != w.ordered {
                stats.reordered_messages += 1;
                // While a prior gap is repaired the peer can stop retrying
                // this complete request. Its ordered reply will follow.
                if !f.reply {
                    f.ack_all(io, stats, &self.flow)?;
                }
            }
            m.ready = Some(bytes);
        }
        Ok(())
    }

    /// Only the ordered prefix may enter the verbs engine or become visible
    /// to the caller. A MORE bit reserves precisely one further message.
    pub fn next_ready(&mut self) -> io::Result<Option<(usize, Instant, Vec<u8>)>> {
        let Some(w) = self.inflight.as_mut().filter(|w| !w.done()) else {
            return Ok(None);
        };
        let width = w.messages.len() as u64;
        let i = (w.ordered % width) as usize;
        let m = &mut w.messages[i];
        let Some(data) = m.ready.take() else {
            return Ok(None);
        };
        if m.seq != w.ordered {
            return Err(ErrorKind::InvalidData.into());
        }
        if m.wire.more {
            if w.reserved != w.ordered + width {
                return Err(ErrorKind::InvalidData.into());
            }
            self.rx_psn = self
                .rx_psn
                .checked_add(STRIDE)
                .ok_or(ErrorKind::InvalidData)?;
            self.tx_psn = self
                .tx_psn
                .checked_add(STRIDE)
                .ok_or(ErrorKind::InvalidData)?;
            w.reserved += 1;
        }
        w.ordered += 1;
        w.since = Instant::now();
        Ok(Some((i, m.sent, data)))
    }
    pub fn reply(
        &mut self,
        qp: u32,
        epoch: u64,
        i: usize,
        payload: Vec<u8>,
        io: &mut dyn Transport,
        stats: &mut Stats,
    ) -> io::Result<()> {
        let w = self.inflight.as_mut().ok_or(ErrorKind::InvalidData)?;
        w.messages[i]
            .wire
            .start(epoch, qp, true, payload, io, stats)?;
        w.note_start(i);
        let unacked = w.messages.iter().filter(|m| m.wire.busy()).count();
        stats.peak_unacked_replies = stats.peak_unacked_replies.max(unacked);
        stats.inflight_requests += 1;
        Ok(())
    }
    /// The client needs just the high-water mark once every reply arrived.
    /// Late replies still get re-ACKed after this storage is freed.
    pub fn retire_received(&mut self) -> bool {
        if self.inflight.as_ref().is_some_and(|w| w.done()) {
            self.inflight = None;
            true
        } else {
            false
        }
    }

    pub fn busy(&self) -> bool {
        self.tx.is_some()
    }
    pub fn start(
        &mut self,
        epoch: u64,
        qp: u32,
        reply: bool,
        payload: Vec<u8>,
        io: &mut dyn Transport,
        stats: &mut Stats,
    ) -> io::Result<()> {
        let len = payload.len();
        if !(1..=MAX_TRANSFER + 64).contains(&len) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let header = Frame {
            reply,
            ack: false,
            epoch,
            qp,
            width: self.width,
            more: self.more,
            index: self.index,
            start: self.tx_psn,
            len,
            i: 0,
            mask: 0,
        };
        self.tx_psn = self
            .tx_psn
            .checked_add(len.div_ceil(CHUNK) as u64)
            .ok_or(ErrorKind::InvalidData)?;
        let mut tx = Flight {
            flow: self.flow.clone(),
            header,
            payload,
            base: 0,
            slots: VecDeque::new(),
        };
        tx.send_window(io, stats)?;
        self.tx = Some(tx);
        Ok(())
    }
    pub fn tick(
        &mut self,
        io: &mut dyn Transport,
        stats: &mut Stats,
        wait: &mut Duration,
    ) -> io::Result<()> {
        if let Some(w) = self.inflight.as_mut() {
            let now = Instant::now();
            // Every gap has a deadline, even if its entire request was lost.
            if !w.done() && now.duration_since(w.since) >= OP_TIMEOUT {
                return Err(ErrorKind::TimedOut.into());
            }
            if let Some(at) = w.short_deadline
                && at > now
            {
                *wait = (*wait).min(at - now);
                // A window and a root-level non-window transmission are
                // mutually exclusive, in both directions.
                debug_assert!(self.tx.is_none() && self.partial_since.is_none());
                return Ok(());
            }
            let mut next = Some(now + BEAT);
            // Begin at the ordered head, not array index zero after a wrap.
            // Pending retries remain eligible even while cwnd is exhausted.
            let width = w.messages.len();
            let first = w.ordered as usize % width;
            for i in 0..width {
                let m = &mut w.messages[(first + i) % width];
                if let Some(tx) = &mut m.wire.tx {
                    if tx.base == 0 && tx.slots.is_empty() {
                        m.sent = now;
                    }
                    tx.progress(now, io, stats, wait)?;
                    if let Some(at) = next {
                        next = tx
                            .slots
                            .front()
                            .filter(|_| tx.header.len <= CHUNK)
                            .map(|s| at.min(s.due(&self.flow)));
                    }
                }
            }
            w.short_deadline = next;
        }
        if self
            .partial_since
            .is_some_and(|t| t.elapsed() >= OP_TIMEOUT)
        {
            return Err(ErrorKind::TimedOut.into());
        }
        if let Some(tx) = self.tx.as_mut() {
            tx.progress(Instant::now(), io, stats, wait)?;
        }
        Ok(())
    }
    /// Return only complete, new messages. Receiving the next request/reply
    /// also confirms delivery of our previous reply/request on this QP.
    pub fn accept(
        &mut self,
        f: Frame,
        bytes: &[u8],
        io: &mut dyn Transport,
        stats: &mut Stats,
    ) -> io::Result<Option<Vec<u8>>> {
        self.accept_with(f, bytes, io, stats, false)
    }
    fn accept_with(
        &mut self,
        f: Frame,
        bytes: &[u8],
        io: &mut dyn Transport,
        stats: &mut Stats,
        refill_ack: bool,
    ) -> io::Result<Option<Vec<u8>>> {
        if self.width == 0 {
            self.flow.receive(HEADER + bytes.len(), f.mask != 0);
        }
        let chunks = f.len.div_ceil(CHUNK);
        if f.ack {
            if let Some(tx) = self.tx.as_mut() {
                tx.acknowledge(f, stats);
                if tx.base == tx.header.len.div_ceil(CHUNK) {
                    self.tx = None;
                }
            }
            return Ok(None);
        }
        let ack = |i: usize, mask: u16| Frame {
            reply: !f.reply,
            ack: true,
            i,
            mask,
            ..f
        };
        if f.start < self.rx_psn {
            stats.duplicates += 1;
            if !f.reply
                && f.i == 0
                && self.replay_start == Some(f.start)
                && f.start + chunks as u64 == self.rx_psn
                && let Some(tx) = &mut self.tx
                && tx.header.reply
                && !tx.slots.is_empty()
            {
                // Fast replay one outstanding fragment, at most once per
                // request. Further repair uses the normal bounded RTOs.
                let start = tx.base * CHUNK;
                let data = &tx.payload[start..(start + CHUNK).min(tx.payload.len())];
                Frame {
                    i: tx.base,
                    ..tx.header
                }
                .send(io, data, stats, &self.flow)?;
                tx.slots[0].replayed = true;
                self.flow.replay(self.cached_atomics);
                self.replay_start = None;
                stats.replays += 1;
                stats.retransmits += 1;
            }
            if f.start + chunks as u64 <= self.rx_psn {
                ack(chunks, 0).send(io, &[], stats, &self.flow)?;
            }
            return Ok(None);
        }
        // A new ordinary request can retire a previous window only after
        // every ordered request was dispatched. A delayed legacy packet
        // cannot evict a response cache or bypass a missing request.
        if self.inflight.as_ref().is_some_and(|w| !w.done()) {
            return Ok(None);
        }
        if f.start != self.rx_psn || (!self.rx.is_empty() && self.rx.len() != f.len) {
            return Ok(None);
        }
        if f.i < self.base || f.i >= self.base + WINDOW || self.mask & (1 << (f.i - self.base)) != 0
        {
            stats.duplicates += 1;
            ack(self.base, self.mask).send(io, &[], stats, &self.flow)?;
            return Ok(None);
        }
        self.inflight = None;
        if f.reply
            && let Some(tx) = &self.tx
        {
            tx.implicit_ack();
        }
        self.tx = None;
        if self.rx.is_empty() {
            self.rx.resize(f.len, 0);
            self.partial_since = Some(Instant::now());
        }
        let pos = f.i * CHUNK;
        self.rx[pos..pos + bytes.len()].copy_from_slice(bytes);
        self.mask |= 1 << (f.i - self.base);
        while self.mask & 1 != 0 {
            self.mask >>= 1;
            self.base += 1;
        }
        // A completed request is implicitly acknowledged by its reliable reply.
        // A congestion cut can consume the last available credit when we
        // sample the RTT above. In that case ACK explicitly before waiting.
        // Only width one can rely on a second credit belonging to the same
        // message. Never defer a selective ACK, a gap closure or the final
        // reply ACK. Duplicate fragments take the immediate re-ACK path.
        let pair_pending = f.width == 1
            && self.base < chunks
            && self.mask == 0
            && f.i + 1 == self.base
            && !self.base.is_multiple_of(2);
        if !pair_pending
            && (self.base != chunks || (f.reply && (!refill_ack || self.flow.available() == 0)))
        {
            ack(self.base, self.mask).send(io, &[], stats, &self.flow)?;
        }
        if self.base < chunks {
            return Ok(None);
        }
        self.replay_start = (!f.reply).then_some(f.start);
        if !f.reply {
            self.cached_atomics = protocol::atomic_results(&self.rx);
        }
        self.rx_psn += chunks as u64;
        self.base = 0;
        self.partial_since = None;
        if chunks > 1 {
            stats.reassembled += 1;
        }
        Ok(Some(std::mem::take(&mut self.rx)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Socket;

    fn packet() -> Frame {
        Frame {
            width: 0,
            more: false,
            index: 0,
            epoch: 7,
            qp: 2,
            reply: false,
            ack: false,
            start: 0,
            len: 5,
            i: 0,
            mask: 0,
        }
    }

    #[test]
    fn reject_truncation_crc_reserved_fields_and_impossible_ack() -> io::Result<()> {
        let (mut a, mut b) = Socket::pair("udp")?;
        let mut buf = [0; PACKET];
        let mut stats = Stats::default();
        packet().send(&mut a, b"hello", &mut stats, &Lane::default().flow)?;
        let n = b.receive(&mut buf, Duration::from_secs(1))?;
        assert_eq!(Frame::decode(&buf[..n]).unwrap().1, b"hello");
        for i in 0..n {
            assert!(Frame::decode(&buf[..i]).is_none());
            buf[i] ^= 1;
            assert!(Frame::decode(&buf[..n]).is_none());
            buf[i] ^= 1;
        }
        for f in [
            Frame {
                ack: true,
                i: 1,
                mask: 2,
                ..packet()
            },
            Frame {
                ack: true,
                i: 2,
                ..packet()
            },
            Frame {
                ack: true,
                start: u64::MAX,
                ..packet()
            },
            Frame {
                ack: true,
                epoch: 0,
                ..packet()
            },
        ] {
            f.send(&mut a, &[], &mut stats, &Lane::default().flow)?;
            let n = b.receive(&mut buf, Duration::from_secs(1))?;
            assert!(Frame::decode(&buf[..n]).is_none());
        }
        Ok(())
    }

    #[test]
    fn selective_ack_never_slides_past_hole_or_retransmits_sacked_frames() -> io::Result<()> {
        let (mut a, mut b) = Socket::pair("udp")?;
        let mut stats = Stats::default();
        let mut lane = Lane::default();
        lane.start(
            1,
            1,
            false,
            vec![42; CHUNK * (WINDOW + 1)],
            &mut a,
            &mut stats,
        )?;
        let mut buf = [0; PACKET];
        for i in 0..WINDOW {
            let n = b.receive(&mut buf, Duration::from_secs(1))?;
            assert_eq!(Frame::decode(&buf[..n]).unwrap().0.i, i);
        }
        let tx = lane.tx.as_mut().unwrap();
        let ack = Frame {
            reply: true,
            ack: true,
            mask: (1 << WINDOW) - 2,
            ..tx.header
        };
        tx.acknowledge(ack, &mut stats);
        assert_eq!(stats.sack_hits, WINDOW as u64 - 1);
        assert_eq!(tx.base, 0);
        for slot in &mut tx.slots {
            slot.deadline = Instant::now();
        }
        tx.send_window(&mut a, &mut stats)?;
        assert_eq!(stats.retransmits, 1);
        let n = b.receive(&mut buf, Duration::from_secs(1))?;
        assert_eq!(Frame::decode(&buf[..n]).unwrap().0.i, 0);
        tx.acknowledge(
            Frame {
                i: 1,
                mask: 0,
                ..ack
            },
            &mut stats,
        );
        assert_eq!(tx.base, WINDOW);
        tx.send_window(&mut a, &mut stats)?;
        let n = b.receive(&mut buf, Duration::from_secs(1))?;
        assert_eq!(Frame::decode(&buf[..n]).unwrap().0.i, WINDOW);
        Ok(())
    }
}

#[cfg(test)]
mod boundary_tests {
    use super::*;
    #[derive(Default)]
    struct Capture(Vec<Vec<u8>>);
    impl Transport for Capture {
        fn transmit(&mut self, data: &[u8]) -> io::Result<()> {
            self.0.push(data.to_vec());
            Ok(())
        }
        fn receive(&mut self, _: &mut [u8], _: Duration) -> io::Result<usize> {
            unreachable!()
        }
    }
    fn frame() -> Frame {
        Frame {
            width: 0,
            more: false,
            index: 0,
            epoch: 1,
            qp: 1,
            reply: false,
            ack: false,
            start: 0,
            len: 1,
            i: 0,
            mask: 0,
        }
    }
    #[test]
    fn single_message_pairs_acks_but_never_waits_for_a_shared_credit_or_a_hole() {
        fn receive(width: u8, order: &[usize]) -> Vec<(usize, u16)> {
            let (mut io, mut stats) = (Capture::default(), Stats::default());
            let mut lane = Lane {
                width,
                ..Lane::default()
            };
            let body = [0x36; CHUNK];
            for &i in order {
                let f = Frame {
                    width,
                    reply: true,
                    len: CHUNK * 5,
                    i,
                    ..frame()
                };
                let complete = lane.accept(f, &body, &mut io, &mut stats).unwrap();
                if i == 4 {
                    assert_eq!(complete.unwrap(), body.repeat(5));
                }
            }
            io.0.iter()
                .map(|packet| {
                    let (f, p) = Frame::decode(packet).unwrap();
                    assert!(f.ack && !f.reply && p.is_empty());
                    (f.i, f.mask)
                })
                .collect()
        }
        assert_eq!(receive(1, &[0, 1, 2, 3, 4]), [(2, 0), (4, 0), (5, 0)]);
        assert_eq!(
            receive(1, &[0, 0, 1, 3, 2, 4]),
            [(1, 0), (2, 0), (2, 2), (4, 0), (5, 0)]
        );
        assert_eq!(
            receive(1, &[2, 0, 1, 3, 4]),
            [(0, 4), (1, 2), (3, 0), (4, 0), (5, 0)]
        );
        for width in [0, 2, 8, 16, 32] {
            assert_eq!(
                receive(width, &[0, 1, 2, 3, 4]),
                [(1, 0), (2, 0), (3, 0), (4, 0), (5, 0)]
            );
        }
    }
    #[test]
    fn reject_bad_window_dimensions_offsets_and_control_traffic() {
        let (mut io, mut stats) = (Capture::default(), Stats::default());
        for f in [
            Frame {
                width: 33,
                ..frame()
            },
            Frame {
                width: 1,
                index: 1,
                ..frame()
            },
            Frame {
                width: 0,
                more: false,
                index: 1,
                ..frame()
            },
            Frame {
                width: 2,
                index: 1,
                start: 63,
                ..frame()
            },
            Frame {
                width: 2,
                start: u64::MAX - 64,
                ..frame()
            },
            Frame {
                width: 1,
                qp: 0,
                ..frame()
            },
            Frame {
                width: 1,
                qp: HEART,
                ..frame()
            },
        ] {
            f.send(&mut io, &[1], &mut stats, &Lane::default().flow)
                .unwrap();
            assert!(Frame::decode(io.0.last().unwrap()).is_none());
        }
    }
    #[test]
    fn an_incomplete_window_rejects_newer_traffic_until_repaired_or_expired() {
        let (mut io, mut stats, mut lane) = (Capture::default(), Stats::default(), Lane::default());
        let tail = Frame {
            width: 2,
            index: 1,
            start: STRIDE,
            ..frame()
        };
        lane.accept_inflight(tail, &[4], &mut io, &mut stats)
            .unwrap();
        assert!(lane.next_ready().unwrap().is_none());
        let next = Frame {
            start: 2 * STRIDE,
            ..frame()
        };
        assert!(
            lane.accept(next, &[5], &mut io, &mut stats)
                .unwrap()
                .is_none()
        );
        for f in [
            Frame { width: 2, ..next },
            Frame {
                width: 1,
                ..frame()
            },
            Frame {
                width: 2,
                index: 1,
                start: STRIDE + 1,
                ..frame()
            },
        ] {
            lane.accept_inflight(f, &[5], &mut io, &mut stats).unwrap();
            assert!(lane.next_ready().unwrap().is_none());
        }
        assert_eq!(stats.inflight_windows, 1);
        let w = lane.inflight.as_mut().unwrap();
        assert_eq!(w.messages[1].ready.as_deref(), Some([4u8].as_slice()));
        w.since = Instant::now() - OP_TIMEOUT;
        let mut wait = BEAT;
        assert_eq!(
            lane.tick(&mut io, &mut stats, &mut wait)
                .unwrap_err()
                .kind(),
            ErrorKind::TimedOut
        );
    }
    #[test]
    fn window_cut_keeps_outstanding_slots_and_limits_new_transmissions() {
        let (mut io, mut stats) = (Capture::default(), Stats::default());
        let observer = Observer::default();
        let flow = observer.open(1, Config::default());
        let mut lane = Lane::new(flow.clone());
        lane.start(1, 1, false, vec![4; CHUNK * 32], &mut io, &mut stats)
            .unwrap();
        assert_eq!(io.0.len(), WINDOW);
        for _ in 0..32 {
            flow.rtt(Duration::from_micros(40));
        }
        for _ in 0..128 {
            flow.rtt(Duration::from_millis(4));
        }
        assert_eq!(observer.qp_metrics(1).unwrap().cwnd, 2);
        let tx = lane.tx.as_mut().unwrap();
        tx.send_window(&mut io, &mut stats).unwrap();
        assert_eq!(tx.slots.len(), WINDOW);
        let ack = Frame {
            reply: true,
            ack: true,
            i: WINDOW - 1,
            ..tx.header
        };
        tx.acknowledge(ack, &mut stats);
        tx.send_window(&mut io, &mut stats).unwrap();
        assert_eq!((tx.base, tx.slots.len()), (WINDOW - 1, 2));
        assert_eq!(io.0.len(), WINDOW + 1);
        assert_eq!(flow.available(), 0);
        drop(lane);
        assert_eq!(flow.available(), 2);
        // A fresh message after all old slots retire must use *both*
        // credits at the floor, even when no prior fragment is outstanding.
        let mut next = Lane::new(flow.clone());
        let sent = io.0.len();
        next.start(1, 1, false, vec![1; CHUNK * 4], &mut io, &mut stats)
            .unwrap();
        assert_eq!(io.0.len() - sent, 2);
        assert_eq!(flow.available(), 0);
        drop(next);
        assert_eq!(flow.available(), 2);
    }

    #[test]
    fn v5_hole_repair_respects_age_displacement_and_retry_budget() {
        let (mut io, mut stats) = (Capture::default(), Stats::default());
        let observer = Observer::default();
        let flow = observer.open(1, CcMode::V5);
        let mut lane = Lane::new(flow.clone());
        lane.start(1, 1, false, vec![3; CHUNK * 5], &mut io, &mut stats)
            .unwrap();
        let tx = lane.tx.as_mut().unwrap();
        let ack = Frame {
            reply: true,
            ack: true,
            i: 0,
            mask: 0b110,
            ..tx.header
        };
        let now = Instant::now();
        for slot in &mut tx.slots {
            slot.sent = now;
            slot.deadline = now + Duration::from_secs(1);
        }
        tx.acknowledge(ack, &mut stats);
        assert_eq!(tx.slots[0].due(&flow), tx.slots[0].deadline);
        tx.acknowledge(
            Frame {
                mask: 0b11110,
                ..ack
            },
            &mut stats,
        );
        assert!(tx.slots[0].due(&flow) < tx.slots[0].deadline);
        assert!(tx.slots[0].due(&flow) >= now + Duration::from_micros(1600));
        tx.slots[0].sent = now - Duration::from_millis(5);
        let mut wait = BEAT;
        tx.progress(Instant::now(), &mut io, &mut stats, &mut wait)
            .unwrap();
        assert_eq!(io.0.len(), 6);
        assert_eq!(Frame::decode(&io.0[5]).unwrap().0.i, 0);
        assert_eq!(tx.slots[0].attempts, 2);
        assert_eq!(tx.slots[0].due(&flow), tx.slots[0].deadline);
        let metrics = observer.qp_metrics(1).unwrap();
        assert_eq!(
            (
                metrics.early_retries,
                metrics.isolated_losses,
                metrics.pressure_losses
            ),
            (1, 1, 0)
        );
        assert_eq!(metrics.cwnd, MAX_INFLIGHT as u64);
        tx.acknowledge(
            Frame {
                i: 5,
                mask: 0,
                ..ack
            },
            &mut stats,
        );
        assert_eq!(observer.qp_metrics(1).unwrap().rtt_samples, 2);
        assert_eq!(flow.available(), MAX_INFLIGHT);
    }

    #[test]
    fn outside_sent_ack_does_not_advance() {
        let (mut io, mut stats, mut lane) = (Capture::default(), Stats::default(), Lane::default());
        lane.start(1, 1, false, vec![4; CHUNK * 13], &mut io, &mut stats)
            .unwrap();
        assert_eq!(io.0.len(), 12);
        let f = Frame {
            reply: true,
            ack: true,
            i: 13,
            ..lane.tx.as_ref().unwrap().header
        };
        lane.accept(f, &[], &mut io, &mut stats).unwrap();
        assert_eq!(lane.tx.as_ref().unwrap().base, 0);
        assert_eq!(lane.tx.as_ref().unwrap().slots.len(), 12);
    }
    #[test]
    fn reject_outside_receive_window() {
        let (mut io, mut stats, mut lane) = (Capture::default(), Stats::default(), Lane::default());
        let f = Frame {
            i: 12,
            len: CHUNK * 13,
            ..frame()
        };
        assert!(
            lane.accept(f, &[5; CHUNK], &mut io, &mut stats)
                .unwrap()
                .is_none()
        );
        let (ack, _) = Frame::decode(io.0.last().unwrap()).unwrap();
        assert!(ack.ack);
        assert_eq!((ack.i, ack.mask), (0, 0));
        assert!(lane.rx.is_empty());
    }
    #[test]
    fn idempotent_single_request_and_reack() {
        let (mut io, mut stats, mut lane) = (Capture::default(), Stats::default(), Lane::default());
        let f = frame();
        assert_eq!(
            lane.accept(f, &[12], &mut io, &mut stats).unwrap(),
            Some(vec![12])
        );
        lane.start(1, 1, true, vec![0, 9], &mut io, &mut stats)
            .unwrap();
        assert_eq!(lane.accept(f, &[12], &mut io, &mut stats).unwrap(), None);
        assert_eq!(stats.duplicates, 1);
        assert_eq!(stats.replays, 1);
        assert_eq!(io.0[0], io.0[1]);
        let (ack, _) = Frame::decode(io.0.last().unwrap()).unwrap();
        assert!(ack.ack);
        assert_eq!(ack.i, 1);
        assert_eq!(lane.tx.as_ref().unwrap().payload, [0, 9]);
    }
    #[test]
    fn expire_partial_assembly() {
        let (mut io, mut stats, mut lane) = (Capture::default(), Stats::default(), Lane::default());
        let f = Frame {
            i: 1,
            len: CHUNK + 1,
            ..frame()
        };
        assert_eq!(lane.accept(f, &[9], &mut io, &mut stats).unwrap(), None);
        assert!(lane.partial_since.is_some());
        lane.partial_since = Some(Instant::now() - Duration::from_secs(16));
        let mut wait = Duration::from_millis(250);
        assert_eq!(
            lane.tick(&mut io, &mut stats, &mut wait)
                .unwrap_err()
                .kind(),
            ErrorKind::TimedOut
        );
    }
    #[test]
    fn backoff_cap_and_retry_budget() {
        let (mut io, mut stats, mut lane) = (Capture::default(), Stats::default(), Lane::default());
        lane.start(1, 1, false, vec![1], &mut io, &mut stats)
            .unwrap();
        let tx = lane.tx.as_mut().unwrap();
        assert_eq!(stats.max_rto_ms, 8);
        for rto in [16, 32, 64, 128, 256, 512, 512, 512] {
            tx.slots[0].deadline = Instant::now();
            let t = Instant::now();
            tx.send_window(&mut io, &mut stats).unwrap();
            assert!(tx.slots[0].deadline >= t + Duration::from_millis(rto));
            assert!(tx.slots[0].deadline <= Instant::now() + Duration::from_millis(rto));
            assert_eq!(stats.max_rto_ms, rto);
        }
        tx.slots[0].deadline = Instant::now();
        assert_eq!(
            tx.send_window(&mut io, &mut stats).unwrap_err().kind(),
            ErrorKind::TimedOut
        );
        assert_eq!(io.0.len(), 9);
    }
}
