#ifndef CUSTOM_CACHE_H
#define CUSTOM_CACHE_H

#include <vector>
#include <algorithm>
#include <shared_mutex>
#include <mutex>
#include <list>
#include <unordered_map>
#include <unordered_set>
#include <iostream>
#include <cassert>
#include <atomic>
#include <memory>
#include <thread>

#pragma once

#define USE_HASHMAP // slightly faster then USE_LIST
#ifndef USE_HASHMAP
#define USE_LIST
#endif

enum EjectionMode
{
    DEFAULT,
    LFU_LRU,
    RANDOM,
    LRU
};

class CacheLineSmall
{
    private:
        std::shared_mutex mutex_;
        std::vector<u_int64_t> vertices;
    public:
        CacheLineSmall();
        CacheLineSmall(std::vector<u_int64_t> &vertices, int byte_size);
        int ReadLine(std::vector<u_int64_t> &out);
        void WriteLine(std::vector<u_int64_t> &vertices);
        
        int byte_size;
        std::atomic_int read_count_a;
};


class CacheLine
{
    private:
        std::shared_mutex mutex_;
        std::vector<u_int64_t> vertices;
        std::vector<std::vector<int64_t>> timestamps;
    public:
        CacheLine();
        CacheLine(std::vector<u_int64_t> &vertices, std::vector<std::vector<int64_t>>& times, int byte_size);
        int ReadLine(std::vector<u_int64_t> &out, std::vector<std::vector<int64_t>> &out_times);
        int WriteLine(std::vector<u_int64_t> &vertices, std::vector<std::vector<int64_t>> &times);
        
        std::atomic_int read_count_a;
        int byte_size;
};


class CacheCounter
{
    private:
        std::shared_mutex mutex_;    
        std::list<int> frequency_counter;
        std::list<std::list<u_int64_t>> vertices_2d_dll;

    public:
        CacheCounter();
        bool PopFront(u_int64_t &result);
        void PushFront(u_int64_t vertex);
        int Increment(u_int64_t vertex, int current_count);
        void PrintCounterStats();

        std::unordered_set<int> in_progress;
        std::unordered_map<u_int64_t, int> vertices_count;
};

class CustomCache
{
    private:
        std::shared_mutex mutex_;
        int size = 1*1*4096;
        int size_zeros;
        int num_used = 0;
        int zero_count = 0;
        int capacity = 32*1024*1024 / 8; // in Bytes, total size estimation
        int byte_size = 0;

        // // For O(n) access/write times
        // std::vector<bool> cacheline_in_use; // used as invalidate, redundant?
        // std::vector<int> read_count;
        // std::vector<u_int64_t> source_vertex;
        // std::vector<CacheLine> target_vertices;

        // // For O(1) access/write times
        // std::unordered_map<u_int64_t, int> read_count_hash;
        // std::unordered_map<u_int64_t, CacheLine> cache_hash;
        // std::unordered_map<u_int64_t, CacheLineSmall> cache_hash_s;
        // For LFU & LRU ejection policy
        // std::shared_ptr<CacheCounter> frequency_counters;
        // std::list<std::list<u_int64_t>> vertices_dll;
        // std::list<int> freq_counter;
        // // For Random OR LRU ejection policy
        // std::list<u_int64_t> vertices_list;

        // // New for Re-using "Cachelines" & ejecting smaller key-value pairs in hashmap
        // std::unordered_map<u_int64_t, int> index_map;
        // std::vector<CacheLineSmall> target_vertices_s;

        // std::unordered_set<u_int64_t> zero_vertices_set;
        // std::list<u_int64_t> zero_vertices_list;

        // Cache-sharding (8 cache banks) for less multi-threaded contention
        std::vector<CacheCounter> cluster_freq_counter = std::vector<CacheCounter>(8);
        std::vector<std::unordered_map<u_int64_t, CacheLine>> cluster_cache = std::vector<std::unordered_map<u_int64_t, CacheLine>>(8);
        std::vector<std::unordered_map<u_int64_t, CacheLineSmall>> cluster_s_cache = std::vector<std::unordered_map<u_int64_t, CacheLineSmall>>(8);
        std::vector<std::unordered_set<u_int64_t>> cluster_zero_vertices_set = std::vector<std::unordered_set<u_int64_t>>(8);
        std::vector<std::list<u_int64_t>> cluster_zero_vertices_list = std::vector<std::list<u_int64_t>>(8);
        std::vector<int> cluster_size_used = std::vector<int>(8);
        std::vector<int> cluster_zero_size_used = std::vector<int>(8);
        bool use_cluster = true;

    public:
        // CustomCache(int num_cache_entries=1*0*4096);
        CustomCache(bool use_cacheline_small=false);
        CustomCache(bool use_cacheline_small, int new_size);
        CustomCache(const CustomCache& old);
        bool Read(u_int64_t vertex, std::vector<u_int64_t> &out);
        bool Read(u_int64_t vertex, std::vector<u_int64_t> &out, std::vector<std::vector<int64_t>> &out_times);
        void Write(u_int64_t vertex, std::vector<u_int64_t> &vertices);
        void Write(u_int64_t vertex, std::vector<u_int64_t> &vertices, std::vector<std::vector<int64_t>>& times);
        int LFU_LRU(int cluster_index);
        int FIFO(int cluster_index);
        void Resize(int new_size);
        int GetSize(bool debug=false);
        
        void PrintCounterStats();
        
        /* Rest of the methods listed below were once used, but are not used anymore. */
        // int LFU_LRU();  // final
        // int FIFO(bool use_zero_vertices);
        // int RandomEject();        

        bool use_cacheline_small;
        EjectionMode  ejection_mode = EjectionMode::LFU_LRU;
        // std::atomic_int32_t zero_count = 0;
};

#endif