#include "pgaslite/bootstrap.hpp"
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstring>
#include <fstream>
#include <iostream>
#include <limits>
#include <thread>
#ifdef _WIN32
#define NOMINMAX
#include <windows.h>
#include <psapi.h>
#elif defined(__linux__)
#include <unistd.h>
#endif

namespace {
using Clock = std::chrono::steady_clock;
constexpr size_t N = 5, slots = 16, batch = 256, record_bytes = 256;
constexpr size_t stride = 8 + batch * record_bytes, lane_bytes = slots * stride;
constexpr uint64_t eos = UINT64_MAX;
struct Record { uint64_t key, event, timestamp, value; char payload[224]; };
static_assert(sizeof(Record) == record_bytes, "wire layout");
struct Entry { uint64_t count=0, sum=0, first=UINT64_MAX, last=0; };
uint64_t resident_bytes() {
#ifdef _WIN32
    PROCESS_MEMORY_COUNTERS info{};
    if(K32GetProcessMemoryInfo(GetCurrentProcess(), &info, sizeof info)) return info.WorkingSetSize;
#elif defined(__linux__)
    uint64_t total=0, resident=0; std::ifstream stat("/proc/self/statm");
    if(stat>>total>>resident) return resident*sysconf(_SC_PAGESIZE);
#endif
    return 0;
}
uint64_t mix(uint64_t x) {
    x ^= x >> 30; x *= 0xbf58476d1ce4e5b9ULL;
    x ^= x >> 27; x *= 0x94d049bb133111ebULL;
    return x ^ (x >> 31);
}
size_t owner(uint64_t key) {
    size_t result=0; uint64_t best=0;
    for(size_t i=0;i<N;++i) {
        auto score=mix(key ^ mix(i+0x9e3779b97f4a7c15ULL));
        if(i==0 || score>best) { best=score; result=i; }
    }
    return result;
}
uint64_t number(const std::string& s) {
    if(s.empty() || s.find_first_not_of("0123456789")!=std::string::npos)
        throw std::runtime_error("expected unsigned integer");
    return std::stoull(s);
}
struct Monitor {
    std::atomic<bool> stop{false}, priority{false}, failed{false};
    std::thread thread;
    ~Monitor() { stop=true; if(thread.joinable()) thread.join(); }
};
}

int main(int argc,char** argv) {
 try {
    if(argc<2) throw std::runtime_error("See design/indexing-two-devices.md for commands");
    std::string role=argv[1], input, output;
    if(role!="p0" && role!="worker") throw std::runtime_error("role must be p0 or worker");
    pgaslite::BootstrapConfig cfg;
    cfg.coordinator=role=="p0"; cfg.expected_processes=N; cfg.create_default_blocks=false;
    cfg.startup_timeout=std::chrono::minutes(5);
    cfg.max_total_block_bytes=N*N*lane_bytes;
    size_t expected=N, keys=1000000;
    for(int i=2;i<argc;++i) {
        std::string opt=argv[i];
        if(opt=="--local-test") { cfg.allow_loopback=true; continue; }
        if(++i>=argc) throw std::runtime_error("missing argument");
        std::string v=argv[i];
        if(opt=="--ip") cfg.lan_ip=v;
        else if(opt=="--membership-port" || opt=="--data-port") {
            auto p=number(v); if(!p || p>65535) throw std::runtime_error("invalid port");
            if(opt=="--membership-port") cfg.membership_port=static_cast<uint16_t>(p);
            else cfg.data_port=static_cast<uint16_t>(p);
        } else if(opt=="--bootstrap") {
            auto c=v.find(':'); if(c==std::string::npos) throw std::runtime_error("bootstrap needs IP:port");
            cfg.bootstrap_ip=v.substr(0,c); auto p=number(v.substr(c+1));
            if(!p || p>65535) throw std::runtime_error("invalid port");
            cfg.bootstrap_port=static_cast<uint16_t>(p);
        } else if(opt=="--expect-rank") expected=number(v);
        else if(opt=="--keys") keys=number(v);
        else if(opt=="--input") input=v;
        else if(opt=="--output") output=v;
        else if(opt=="--device") cfg.device_identifier=v;
        else throw std::runtime_error("unknown option: "+opt);
    }
    if(expected>=N || keys==0 || keys>10000000 || input.empty() || output.empty())
        throw std::runtime_error("require --expect-rank 0..4, --keys 1..10000000, --input and --output prefix");
    std::ifstream file(input,std::ios::binary);
    std::ofstream metrics(output+".metrics.csv"), indexfile(output+".index.csv");
    if(!file || !metrics || !indexfile) throw std::runtime_error("cannot open input/output; create output directory first");
    std::vector<Entry> index(keys); // Fixed allocation: 32 bytes per allowed key.
    cfg.on_registered=[&](size_t rank) {
        if(rank!=expected) throw std::runtime_error("wrong rank; stop all processes and launch in guide order");
        std::cout<<"REGISTERED rank="<<rank<<std::endl;
    };
    pgaslite::LanBootstrap session(cfg);
    session.start();
    const size_t self=pgaslite::process_id();
    if(pgaslite::num_processes()!=N) throw std::runtime_error("requires five processes");
    std::vector<pgaslite::BlockSpec> specs;
    for(size_t dest=0;dest<N;++dest) for(size_t src=0;src<N;++src)
        specs.push_back({"lane/"+std::to_string(dest)+"/"+std::to_string(src),lane_bytes,dest});
    auto blocks=pgaslite::register_blocks(specs);
    std::array<pgaslite::QueueHandle,N> gauges;
    for(size_t s=0;s<N;++s) if(s!=self) gauges[s]=pgaslite::register_queue("from_p"+std::to_string(s),slots*batch*record_bytes);
    metrics<<"elapsed_seconds,queue_bytes,queue_items,records_read,records_local,records_sent,records_received,records_indexed,resident_memory_bytes,indexed_per_second";
    for(auto scope:{"local","remote"}) metrics<<","<<scope<<"_reads,"<<scope<<"_writes,"<<scope<<"_read_bytes,"<<scope<<"_write_bytes,"<<scope<<"_read_p95_us,"<<scope<<"_read_p99_us,"<<scope<<"_write_p95_us,"<<scope<<"_write_p99_us";
    for(size_t s=0;s<N;++s) metrics<<",from_p"<<s<<"_bytes";
    metrics<<"\n";
    std::atomic<uint64_t> read{0},local{0},sent{0},received{0},indexed{0};
    pgaslite::barrier(); const auto started=Clock::now();
    Monitor monitor;
    monitor.thread=std::thread([&] {
      try {
        auto next=Clock::now();
        do {
            uint64_t bytes=0,items=0; std::array<uint64_t,N> depths{};
            bool priority=false;
            for(size_t s=0;s<N;++s) if(s!=self) {
                uint64_t count=0;
                for(size_t slot=0;slot<slots;++slot) {
                    uint64_t n=0; pgaslite::read(blocks[self*N+s],slot*stride,&n,8);
                    if(n==eos) priority=true;
                    else { if(n>batch) throw std::runtime_error("invalid queue header"); count+=n; }
                }
                depths[s]=count*record_bytes; bytes+=depths[s]; items+=count;
                pgaslite::update_queue_depth(gauges[s],depths[s],count);
                // Per-lane pressure also triggers draining to prevent skew deadlock.
                priority |= count*5>=slots*batch;
            }
            monitor.priority=priority;
            auto now=Clock::now();
            if(now>=next || monitor.stop) {
                auto m=pgaslite::metrics_snapshot();
                double seconds=std::chrono::duration<double>(now-started).count();
                metrics<<seconds<<','<<bytes<<','<<items<<','<<read<<','<<local<<','<<sent<<','<<received<<','<<indexed<<','<<resident_bytes()<<','<<(seconds>0?indexed.load()/seconds:0);
                for(auto op:{m.local,m.remote}) metrics<<','<<op.reads<<','<<op.writes<<','<<op.read_bytes<<','<<op.write_bytes<<','<<op.read_p95_us<<','<<op.read_p99_us<<','<<op.write_p95_us<<','<<op.write_p99_us;
                for(auto depth:depths) metrics<<','<<depth;
                metrics<<'\n'; metrics.flush();
                if(!metrics) throw std::runtime_error("metrics output failed");
                next=now+std::chrono::seconds(1);
            }
            if(monitor.stop) break;
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        } while(true);
      } catch(const std::exception& e) { std::cerr<<"MONITOR failure: "<<e.what()<<std::endl; monitor.failed=true; }
    });
    std::array<size_t,N> head{},tail{};
    std::array<bool,N> done{}; done[self]=true;
    std::array<std::vector<Record>,N> outgoing;
    auto ingest=[&](const Record& r) {
        if(r.key>=keys || owner(r.key)!=self) throw std::runtime_error("invalid key or wrong owner");
        auto& e=index[r.key]; ++e.count; e.sum+=r.value;
        e.first=std::min(e.first,r.timestamp); e.last=std::max(e.last,r.timestamp); ++indexed;
    };
    auto drain=[&]() {
        bool progress=false;
        for(size_t s=0;s<N;++s) if(!done[s]) {
            auto b=blocks[self*N+s]; auto off=head[s]*stride;
            uint64_t n=0; pgaslite::read(b,off,&n,8);
            if(!n) continue;
            if(n==eos) done[s]=true;
            else {
                if(n>batch) throw std::runtime_error("invalid batch");
                std::array<Record,batch> records;
                pgaslite::read(b,off+8,records.data(),n*record_bytes);
                for(size_t i=0;i<n;++i) ingest(records[i]);
                received+=n;
            }
            uint64_t zero=0; pgaslite::write(b,off,&zero,8);
            head[s]=(head[s]+1)&(slots-1); progress=true;
        }
        return progress;
    };
    auto send=[&](size_t dest,bool end) {
        auto b=blocks[dest*N+self]; auto off=tail[dest]*stride;
        const auto deadline=Clock::now()+std::chrono::minutes(2);
        for(;;) {
            uint64_t busy=0; pgaslite::read(b,off,&busy,8);
            if(!busy) break;
            drain();
            if(monitor.failed || Clock::now()>deadline) throw std::runtime_error("queue stalled or monitor failed");
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        uint64_t n=end?eos:outgoing[dest].size();
        if(!end) pgaslite::write(b,off+8,outgoing[dest].data(),n*record_bytes);
        // Publish only after the complete payload is acknowledged; single writer per lane.
        pgaslite::write(b,off,&n,8);
        if(!end) { sent+=n; outgoing[dest].clear(); }
        tail[dest]=(tail[dest]+1)&(slots-1);
    };
    std::array<Record,batch> input_batch;
    for(;;) {
        if(monitor.failed) throw std::runtime_error("monitor failed");
        if(monitor.priority) { while(drain()) {} }
        file.read(reinterpret_cast<char*>(input_batch.data()),sizeof input_batch);
        auto bytes=file.gcount();
        if(bytes%record_bytes || file.bad()) throw std::runtime_error("truncated or unreadable input");
        if(!bytes) break;
        for(size_t i=0;i<static_cast<size_t>(bytes)/record_bytes;++i) {
            const auto& r=input_batch[i]; if(r.key>=keys) throw std::runtime_error("key exceeds --keys");
            ++read; auto dest=owner(r.key);
            if(dest==self) { ingest(r); ++local; }
            else { outgoing[dest].push_back(r); if(outgoing[dest].size()==batch) send(dest,false); }
        }
    }
    for(size_t d=0;d<N;++d) if(d!=self) { if(!outgoing[d].empty()) send(d,false); send(d,true); }
    auto deadline=Clock::now()+std::chrono::minutes(2);
    while(!std::all_of(done.begin(),done.end(),[](bool x){return x;})) {
        if(drain()) deadline=Clock::now()+std::chrono::minutes(2);
        else std::this_thread::sleep_for(std::chrono::milliseconds(1));
        if(monitor.failed || Clock::now()>deadline) throw std::runtime_error("final drain stalled");
    }
    pgaslite::barrier();
    double seconds=std::chrono::duration<double>(Clock::now()-started).count();
    monitor.stop=true; monitor.thread.join();
    if(monitor.failed) throw std::runtime_error("monitor failed");
    indexfile<<"key,count,value_sum,first_timestamp,last_timestamp\n";
    for(size_t k=0;k<keys;++k) if(index[k].count) {
        auto& e=index[k]; indexfile<<k<<','<<e.count<<','<<e.sum<<','<<e.first<<','<<e.last<<'\n';
    }
    indexfile.close(); if(!indexfile) throw std::runtime_error("index output failed");
    for(auto b:blocks) pgaslite::release_block(b);
    pgaslite::finalize();
    std::cout<<"PASS rank="<<self<<" read="<<read<<" indexed="<<indexed<<" sent="<<sent<<" received="<<received<<" ingestion_seconds="<<seconds<<std::endl;
    return 0;
 } catch(const std::exception& e) { std::cerr<<"INDEXING failure: "<<e.what()<<std::endl; return 1; }
}
