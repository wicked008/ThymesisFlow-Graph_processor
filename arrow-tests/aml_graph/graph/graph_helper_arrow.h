#ifndef GRAPH_HELPER_ARROW_H
#define GRAPH_HELPER_ARROW_H

#include "graph_helper.h"

#include <arrow/api.h>
#include <arrow/io/api.h>
#include <arrow/result.h>
#include <arrow/compute/api.h>

#include <iostream>
#include <vector>
#include <set>

struct RemoteGraph {
    std::shared_ptr<arrow::Array> source_array;
    std::shared_ptr<arrow::Array> target_array;
    std::shared_ptr<arrow::Array> time_array;

    const uint64_t* source;
    const uint64_t* target;
    const int64_t* time;

    RemoteGraph() : source(nullptr), target(nullptr), time(nullptr) {}
    // RemoteGraph(const uint64_t* s, const uint64_t* t, const int64_t* time) : source(s), target(t), time(time) {}

};

arrow::Result<shared_ptr<arrow::Table>> CreateArrowInMemoryGraph(
    vector<unordered_map<u_int64_t, vector<int64_t>>>& graph, arrow::MemoryPool* pool);

arrow::Result<shared_ptr<arrow::Table>> CreateArrowInMemoryGraphV1(
    vector<unordered_map<u_int64_t, vector<int64_t>>>& graph
    , arrow::MemoryPool* pool, bool reverse_graph
    , bool debug_print = false
);
arrow::Result<shared_ptr<arrow::Table>> CreateArrowInMemoryGraphV2(
    vector<unordered_map<u_int64_t, vector<int64_t>>>& graph
    , arrow::MemoryPool* pool, bool reverse_graph
    , bool debug_print = false
);

arrow::Result<shared_ptr<arrow::Table>> CreateReverseArrowInMemoryGraph(
    vector<unordered_map<u_int64_t, vector<int64_t>>>& r_graph, arrow::MemoryPool* pool);

void DetectScatterGather(const shared_ptr<arrow::Table>& table_graph, edge& test_edge, vector<SCPattern>& patterns);
void DetectScatterGather_V1(const shared_ptr<arrow::Table>& table_graph
    , const shared_ptr<arrow::Table>& r_table_graph
    , edge& test_edge, vector<SCPattern>& patterns
    , long window_size = -1
    , int32_t* scatter_gather_bins = nullptr
    , uint64_t* remote_target = nullptr, int64_t* remote_time = nullptr
    , uint64_t* r_remote_source = nullptr, int64_t* r_remote_time = nullptr
    // , const shared_ptr<RemoteGraph>& remote_graph = nullptr
    // , const shared_ptr<RemoteGraph>& r_remote_graph = nullptr
);
void DetectScatterGather_V2(const shared_ptr<arrow::Table>& table_graph
    , const shared_ptr<arrow::Table>& r_table_graph
    , edge& test_edge, vector<SCPattern>& patterns
    , long window_size = -1
    , int32_t* scatter_gather_bins = nullptr
    , bool debug = false
    , uint64_t* remote_target = nullptr, int64_t* remote_time = nullptr
    , uint64_t* r_remote_source = nullptr, int64_t* r_remote_time = nullptr
    // , const shared_ptr<RemoteGraph>& remote_graph = nullptr
    // , const shared_ptr<RemoteGraph>& r_remote_graph = nullptr
);

// V1 uses less compact table
int FindCycle_V1(const arrow::Table* graph
    , int cycle_length
    , vector<u_int64_t> &path
    // , unordered_map<u_int64_t, vector<u_int64_t>> &h
    // , vector<unordered_set<u_int64_t>> &h
    , vector<vector<u_int64_t>> &found_cycles
    , int depth
    , long trans_time
    , long window_size = -1
    , int32_t* cycle_enumeration_bins = nullptr
    , u_int64_t* remote_target = nullptr, int64_t* remote_time = nullptr
);

int FindCycle_V1_recurse(const arrow::Table* graph
    , int cycle_length
    , vector<u_int64_t> &path
    // , unordered_map<u_int64_t, vector<u_int64_t>> &h
    // , vector<unordered_set<u_int64_t>> &h
    , vector<vector<u_int64_t>> &found_cycles
    , int depth
    , long trans_time
    , long window_size = -1
    , int32_t* cycle_enumeration_bins = nullptr
    , const u_int64_t* remote_target = nullptr, const int64_t* remote_time = nullptr
);

// V2 uses compact table
int FindCycle_V2(const arrow::Table* graph
    , int cycle_length
    , vector<u_int64_t> &path
    // , unordered_map<u_int64_t, vector<u_int64_t>> &h
    // , vector<unordered_set<u_int64_t>> &h
    , vector<vector<u_int64_t>> &found_cycles
    , int depth
    , long trans_time
    , long window_size = -1
    , int32_t* cycle_enumeration_bins = nullptr
    , u_int64_t* remote_target = nullptr, int64_t* remote_time = nullptr
);
    
int FindCycle_V2_recurse(const arrow::Table* graph
    , int cycle_length
    , vector<u_int64_t> &path
    // , unordered_map<u_int64_t, vector<u_int64_t>> &h
    // , vector<unordered_set<u_int64_t>> &h
    , vector<vector<u_int64_t>> &found_cycles
    , int depth
    , long trans_time
    , long window_size = -1
    , int32_t* cycle_enumeration_bins = nullptr
    , const u_int64_t* remote_target = nullptr, const int64_t* remote_time = nullptr
);
#endif
