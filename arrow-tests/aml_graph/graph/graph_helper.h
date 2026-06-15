//
// Created by keyvan on 19-11-24.
//

#ifndef GRAPH_HELPER_H
#define GRAPH_HELPER_H

#include <algorithm>
#include <iostream>
#include <vector>
#include <unordered_map>
#include <set>
#include <unordered_set>
#include <fstream>
#include <sstream>
#include <time.h>

#include <omp.h>

#define MERGE_DEFAULT
#ifndef MERGE_DEFAULT
    #define MERGE_LOOKUP
#endif
// #define DEBUG_SCATTER_GATHER
// #define DEBUG_CYCLE_ENUM

#define USING_SORTED_DATA

using namespace std;


struct edge {
    u_int64_t from;
    u_int64_t to;
    int64_t time;
};

struct SCPattern {
    u_int64_t from;
    int I;
    u_int64_t to;
};

struct row {
    time_t timestamp;
    u_int64_t from;
    u_int64_t to;
    // double amount;
};

template <typename T> bool Contains(T* v, size_t size, T a)
{
    for(int i = 0; i < size; i++){
        if (v[i] == a) return true;
    }
    return false;
}

size_t numberIntersection(const set<u_int64_t>& a, const set<u_int64_t>& b);
size_t numberIntersection(const unordered_set<u_int64_t>& a, const unordered_set<u_int64_t>& b);
void printSet(const set<u_int64_t>& a);
void printSet(const unordered_set<u_int64_t>& a);
void readCSV(const string& file_name, bool has_schema, vector<string>& columns, vector<row>& rows);
void readDefaultCSV(const string& file_name, bool has_schema, vector<string>& columns, vector<row>& rows);

void OrderedRowsToCsv(const string& input_file, vector<string>& columns, const string& output_file);
void RowsToCsv(const vector<row>& rows, vector<string>& columns, const string& output_file);

size_t CreateUniqueId(vector<row>& rows, unordered_map<u_int64_t, u_int64_t>& uniqueId, bool use_same);
void DuplicateRows(vector<row>& rows, unordered_map<u_int64_t, u_int64_t>& ids, vector<row>& new_rows, int multiple = 2);

void CreateInMemoryGraph(vector<row>& rows,
    unordered_map<u_int64_t, u_int64_t>& unique_ids,
    vector<unordered_map<u_int64_t, vector<long>>>& graph_out);

void CreateReverseInMemoryGraph(vector<row>& rows,
    unordered_map<u_int64_t, u_int64_t>& unique_ids,
    vector<unordered_map<u_int64_t, vector<long>>>& r_graph_out);

void DetectScatterGather(edge& test_edge, vector<unordered_map<u_int64_t
    , vector<long>>>& graph
    , vector<SCPattern>& patterns);

void UpdateInMemoryGraph(vector<row>& rows,
    unordered_map<u_int64_t, u_int64_t>& unique_ids,
    int begin, int batch_size,
    vector<unordered_map<u_int64_t, vector<long>>>& graph_out);

void UpdateReverseInMemoryGraph(vector<row>& rows,
    unordered_map<u_int64_t, u_int64_t>& unique_ids,
    int begin, int batch_size,
    vector<unordered_map<u_int64_t, vector<long>>>& r_graph_out);

void DetectScatterGather_V2(edge& test_edge, vector<unordered_map<u_int64_t
    , vector<long>>>& graph
    , vector<unordered_map<u_int64_t, vector<long>>>& r_graph
    , vector<SCPattern>& patterns
    , long window_size = -1
    , int32_t* scatter_gather_bins = nullptr
    , bool debug = false
    );

int FindCycle(vector<unordered_map<u_int64_t, vector<long>>>& graph
    , int cycle_length
    , vector<u_int64_t> &path
    // , vector<unordered_set<u_int64_t>> &h
    // , vector<vector<u_int64_t>> &h
    , vector<vector<u_int64_t>> &found_cycles
    // , unordered_set<u_int64_t> &path_set
    , int depth
    , long trans_time = 0
    , long window_size = -1
    , int32_t* cycle_enumeration_bins = nullptr
    );
bool Contains(vector<u_int64_t>& v, u_int64_t a);

#endif //GRAPH_HELPER_H
