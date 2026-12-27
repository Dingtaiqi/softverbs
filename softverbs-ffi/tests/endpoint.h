/* SPDX-License-Identifier: MIT OR Apache-2.0 */
/* Explicit loopback endpoints for the two standalone C99 consumers.
 * The caller chooses free ports and starts a separate --serve process. */
#ifndef SOFTVERBS_TEST_ENDPOINT_H
#define SOFTVERBS_TEST_ENDPOINT_H
static sv_transport test_endpoint(int argc,char **argv,int server) {
    sv_transport p={0};
    CHECK(argc>=4);
    for(unsigned b=SV_SHM;b<=SV_TCP;b++)if(!strcmp(argv[2],label[b]))p.backend=b;
    CHECK(p.backend);
    if(p.backend==SV_SHM){
        CHECK(argc==4 && strlen(argv[3])<=sizeof(p.name));
        p.name_len=(uint32_t)strlen(argv[3]);
        memcpy(p.name,argv[3],p.name_len);
    }else {
        uint16_t port=(uint16_t)strtoul(argv[3],NULL,10);
        const uint8_t loop[4]={127,0,0,1};
        CHECK(port);
        if(p.backend==SV_TCP){
            CHECK(argc==4);
            if(server){p.local_port=port;memcpy(p.local_ipv4,loop,4);}
            else {p.peer_port=port;memcpy(p.peer_ipv4,loop,4);}
        }else {
            CHECK(argc==5);
            uint16_t other=(uint16_t)strtoul(argv[4],NULL,10);
            CHECK(other && other!=port);
            memcpy(p.local_ipv4,loop,4);memcpy(p.peer_ipv4,loop,4);
            p.local_port=server?port:other;p.peer_port=server?other:port;
        }
    }
    return p;
}
#endif
