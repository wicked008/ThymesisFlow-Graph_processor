//
// Created by keyvan on 19-11-24.
//

#include "graph_helper.h"
#include <cassert>

size_t numberIntersection(const set<u_int64_t>& a, const set<u_int64_t>& b) {
   set<int> intersection;
    set_intersection(a.begin(), a.end(), b.begin(), b.end(),
        inserter(intersection, intersection.begin()));
    return intersection.size();
}

size_t numberIntersection(const unordered_set<u_int64_t>& a, const unordered_set<u_int64_t>& b) {
   unordered_set<int> intersection;
    for (auto t: a){
        if (b.count(t) > 0)
            intersection.insert(t);
    }
    // set_intersection(a.begin(), a.end(), b.begin(), b.end(),
    //     inserter(intersection, intersection.begin()));
    return intersection.size();
}

void printSet(const set<u_int64_t>& a)
{
    for(u_int64_t it : a)
        cout << it << "\t";
    cout << "\n***\n";
}

void printSet(const unordered_set<u_int64_t>& a)
{
    for(u_int64_t it : a)
        cout << it << "\t";
    cout << "\n***\n";
}

// The function removes circular transactions from the dataset as well. NOT ANYMORE!
void readDefaultCSV(const string& file_name, bool has_schema, vector<string>& columns, vector<row>& rows)
{
    fstream file;
    file.open(file_name, ios::in);

    if (!file.is_open()) {
        cout << "File " << file_name << " does not exist." << endl;
    }
    string line, word, temp;
    stringstream s(line);
    // First line is the column names
    if (has_schema) {
        getline(file, line);
        s.str(line);
        while(getline(s, word, ',')) {
            columns.push_back(word);
        }
    }

    struct tm tm = {0};
    tm.tm_isdst = 1;
    time_t time;
    long temp2;
    double amount;
    u_int64_t from, to;
    while (getline(file, line)) {
        // getline(file, line);
        s.clear();
        s.str(line);
        int i = 0;
        bool add = false;
        while (getline(s, word, ',')) {
            switch (i++) {
                // For raw AML data with all columns still in the dataset
                case 0:
                    strptime(word.c_str(), "%Y/%m/%d %H:%M", &tm);
                    time = mktime(&tm);
                    // temp2 = (long)time;
                    // cout << word << endl;
                    // cout << time << endl;
                    // assert(temp2 == time);
                    add = true;
                    break;
                case 2:
                    from = stol(word, nullptr, 16);
                    add = true;
                    break;
                case 4:
                    to = stol(word, nullptr, 16);
                    add = true;
                    break;
                // case 5:
                //     amount = stod(word);
                //     add = true;
                //     break;
                default:
                    break;
            }
        }
        // if (add && from!=to){
        if (add){
            // rows.emplace_back(row{time, from, to, amount});
            rows.emplace_back(row{time, from, to});
        }
    }

}

// The function removes circular transactions from the dataset as well. NOT ANYMORE!
void readCSV(const string& file_name, bool has_schema, vector<string>& columns, vector<row>& rows)
{
    fstream file;
    file.open(file_name, ios::in);

    if (!file.is_open()) {
        cout << "File " << file_name << " does not exist." << endl;
    }
    string line, word, temp;
    stringstream s(line);
    // First line is the column names
    if (has_schema) {
        getline(file, line);
        s.str(line);
        while(getline(s, word, ',')) {
            columns.push_back(word);
        }
    }

    struct tm tm = {0};
    tm.tm_isdst = 1;
    time_t time;
    long temp2;
    double amount;
    u_int64_t from, to;
    while (getline(file, line)) {
        // getline(file, line);
        s.clear();
        s.str(line);
        int i = 0;
        bool add = false;
        while (getline(s, word, ',')) {
            switch (i++) {
                // For raw AML data with all columns still in the dataset
                // case 0:
                //     strptime(word.c_str(), "%Y/%m/%d %H:%M", &tm);
                //     time = mktime(&tm);
                //     // temp2 = (long)time;
                //     // cout << word << endl;
                //     // cout << time << endl;
                //     // assert(temp2 == time);
                //     add = true;
                //     break;
                // case 2:
                //     from = stol(word, nullptr, 16);
                //     add = true;
                //     break;
                // case 4:
                //     to = stol(word, nullptr, 16);
                //     add = true;
                //     break;
                // case 5:
                //     amount = stod(word);
                //     add = true;
                //     break;
                // For compressed data with extra columns removed
                case 0:
                    // strptime(word.c_str(), "%Y/%m/%d %H:%M", &tm);
                    // time = mktime(&tm);
                    // temp2 = (long)time;
                    // cout << "HERE!!!" << endl;
                    // cout << word << endl;
                    time = stol(word,nullptr, 10);
                    // cout << time << endl;
                    // assert(temp2 == time);
                    add = true;
                    break;
                case 1:
                    from = stol(word, nullptr, 16);
                    add = true;
                    break;
                case 2:
                    to = stol(word, nullptr, 16);
                    add = true;
                    break;
                // case 3:
                //     amount = stod(word);
                //     add = true;
                //     break;
                default:
                    break;
            }
        }
        // if (add && from!=to){
        if (add){
            // rows.emplace_back(row{time, from, to, amount});
            rows.emplace_back(row{time, from, to});
        }
    }

}

void OrderedRowsToCsv(const string& input_file, vector<string>& columns, const string& output_file) 
{
    vector<row> rows{};
    cout << "Reading Rows\n";
    // readCSV(input_file, true, columns, rows);
    readDefaultCSV(input_file, true, columns, rows);
    cout << "Finished reading rows, started reordering based on time\n";
    auto compare_rows = [](row r1, row r2)
    {
        return r1.timestamp < r2.timestamp;
    };
    sort(rows.begin(), rows.end(), compare_rows);
    cout << "Starting to write to file\n";
    std::ofstream of;
    of.open(output_file);
    int i = 0;
    // vector<int> active_cols = {0, 2, 4};
    vector<string> cols = {"Timestamp", "Account", "Account.1"};
    for (auto &c: cols){
        of << c;
        i++;
        if(i != columns.size()) of << ",";
    }
    of << "\n";
    for (auto &r: rows) {
        of << std::dec << r.timestamp << "," ;
        of << std::hex << std::uppercase << r.from << "," << r.to << "\n";
    }
    cout << "Write completed!\n";
}

void RowsToCsv(const vector<row>& rows, vector<string>& columns, const string& output_file) 
{
    cout << "Starting to write to file: " << output_file << "\n";
    std::ofstream of;
    of.open(output_file);
    int i = 0;
    for (auto &c: columns){
        of << c;
        i++;
        if(i != columns.size()) of << ",";
    }
    of << "\n";
    for (auto &r: rows) {
        of << std::dec << r.timestamp << "," ;
        of << std::hex << std::uppercase << r.from << "," << r.to << "\n";
    }
    cout << "Write completed!\n";
}

size_t CreateUniqueId(vector<row>& rows, unordered_map<u_int64_t, u_int64_t>& uniqueId, bool use_same)
{
    cout << "Creating unique IDs for " << rows.size() << " rows." << endl;
    if (use_same) {
        cout << "No unique ID created\n";
        for (const row& r: rows) {
            if (uniqueId.count(r.from) == 0) uniqueId.insert({r.from, r.from});
            if (uniqueId.count(r.to) == 0) uniqueId.insert({r.to, r.to});
        }
        return uniqueId.size();
    }

    u_int64_t cnt = 0;
    for (const row& r: rows) {
        if (uniqueId.count(r.from) == 0) uniqueId.insert({r.from, cnt++});
        if (uniqueId.count(r.to) == 0) uniqueId.insert({r.to, cnt++});
    }
    cout << "Number unique bank IDs: " << cnt << endl;
    return cnt;
}

void DuplicateRows(vector<row>& rows, unordered_map<u_int64_t, u_int64_t>& ids, vector<row>& new_rows, int multiple)
{
    cout << "Initial row count: " << rows.size() << endl;
    cout << "Initial id count: " << ids.size() << endl;
    auto bank_count = ids.size();
    for (auto r: rows){
        new_rows.emplace_back(row{r.timestamp, ids[r.from], ids[r.to]});
        for (int i = 1; i < multiple; i++){
            auto new_from = ids[r.from] + bank_count*i;
            auto new_to = ids[r.to] + bank_count*i;
            new_rows.emplace_back(row{r.timestamp+15*i, new_from, new_to});
            if (ids.count(new_from) == 0)   ids.insert({new_from, new_from});
            if (ids.count(new_to) == 0)   ids.insert({new_to, new_to});
        }
    }
    assert(ids.size() == multiple*bank_count);
    assert(new_rows.size() == multiple*rows.size());
    cout << new_rows.size() << endl;
}


void CreateInMemoryGraph(vector<row>& rows,
    unordered_map<u_int64_t, u_int64_t>& unique_ids,
    vector<unordered_map<u_int64_t, vector<long>>>& graph_out)
{
    for(const row& a_row: rows) {
        if(a_row.to == a_row.from)  continue;
        u_int64_t from_id = unique_ids.at(a_row.from);
        u_int64_t to_id = unique_ids.at(a_row.to);
        graph_out[from_id][to_id].push_back(static_cast<long>(a_row.timestamp));
    }
}

void CreateReverseInMemoryGraph(vector<row>& rows,
    unordered_map<u_int64_t, u_int64_t>& unique_ids,
    vector<unordered_map<u_int64_t, vector<long>>>& r_graph_out)
{
    for(const row& a_row: rows) {
        if(a_row.to == a_row.from)  continue;
        u_int64_t from_id = unique_ids.at(a_row.from);
        u_int64_t to_id = unique_ids.at(a_row.to);
        r_graph_out[to_id][from_id].push_back((long)a_row.timestamp);
    }
}

void UpdateInMemoryGraph(vector<row>& rows,
    unordered_map<u_int64_t, u_int64_t>& unique_ids,
    int begin, int batch_size,
    vector<unordered_map<u_int64_t, vector<long>>>& graph_out)
{
    int tmp = min(begin+batch_size, (int)rows.size()-begin);
    for(auto it = rows.begin() + begin; it != rows.begin()+begin+tmp; it++) {
        u_int64_t from_id = unique_ids.at(it->from);
        u_int64_t to_id = unique_ids.at(it->to);
        graph_out[from_id][to_id].push_back((long)it->timestamp);
    }
}

void UpdateReverseInMemoryGraph(vector<row>& rows,
    unordered_map<u_int64_t, u_int64_t>& unique_ids,
    int begin, int batch_size,
    vector<unordered_map<u_int64_t, vector<long>>>& r_graph_out)
{
    int tmp = min(begin+batch_size, (int)rows.size()-begin);
    for(auto it = rows.begin() + begin; it != rows.begin()+begin+tmp; it++) {
        u_int64_t from_id = unique_ids.at(it->from);
        u_int64_t to_id = unique_ids.at(it->to);
        r_graph_out[to_id][from_id].push_back((long)it->timestamp);
    }
}

// V1 Uses only single graph with only the incoming edges
void DetectScatterGather(edge& test_edge, vector<unordered_map<u_int64_t
    , vector<long>>>& graph
    , vector<SCPattern>& patterns)
{
    // phase one
    set<u_int64_t> u_next, v_next;
    for(auto & [key, value]: graph[test_edge.from]) {
        u_next.insert(key);
    }
    for(auto & [key, value]: graph[test_edge.to]) {
        v_next.insert(key);
    }
    
    // // For debugging purposes
    // cout << "NORMAL: \n";
    // cout << "U Next: \n";
    // printSet(u_next);
    // cout << "V Next: \n";
    // printSet(v_next);
    
    set<u_int64_t> w_prev;
    // #pragma omp parallel
    for(u_int64_t w: v_next) {
        w_prev.clear();
        for(int i = 0; i < graph.size(); i++) {
            if(graph[i].count(w) > 0 ) {
                w_prev.insert(i);
            }       
        }
        // cout << "w_prev of vertex " << w << ": ";
        // printSet(w_prev);
        if(int temp = static_cast<int>(numberIntersection(u_next, w_prev)); temp >= 2) {
            #pragma omp critical
            {
                patterns.push_back({test_edge.from, temp, w});
            }
        }

    }

    
    // phase two
    set<u_int64_t> u_prev, v_prev, w_next;
    for(int i = 0; i < graph.size(); i++) {
        if(graph[i].count(test_edge.from) > 0 ) u_prev.insert(i);
        if(graph[i].count(test_edge.to) > 0) v_prev.insert(i);
    }

    // // For debugging purposes
    // cout << "U Prev: \n";
    // printSet(u_prev);
    // cout << "V Prev: \n";
    // printSet(v_prev);

    // #pragma omp parallel
    for(u_int64_t w: u_prev) {
        w_next.clear();
        for(pair<const u_int64_t, vector<long>>& kv: graph[w]) {
            w_next.insert(kv.first);
        }
        // cout << "w_next of vertex " << w << ": ";
        // printSet(w_next);
        if(int temp = static_cast<int>(numberIntersection( v_prev, w_next)); temp >=2 ) {
            #pragma omp critical
            {
                patterns.push_back({w, temp, test_edge.to});
            }
        }

    }
}


// V2 uses 2 graphs, both outgoing and incoming edges
void DetectScatterGather_V2(edge& test_edge, vector<unordered_map<u_int64_t
    , vector<long>>>& graph
    , vector<unordered_map<u_int64_t, vector<long>>>& r_graph
    , vector<SCPattern>& patterns
    , long window_size
    , int32_t* scatter_gather_bins
    , bool debug
    )
{
#ifndef DEBUG_SCATTER_GATHER
    assert(scatter_gather_bins != nullptr);
#endif

    if (test_edge.from == test_edge.to)     return; // Circular transaction

    long min_tw = window_size > 0 ? test_edge.time - window_size : 0;
    long trans_time = test_edge.time;
    u_int64_t u = test_edge.from;
    u_int64_t v = test_edge.to;
    // phase one
    unordered_set<u_int64_t> u_next;
    unordered_set<u_int64_t> v_next; // For debug
    vector<u_int64_t> v_next_vec{};
    // , v_next;
    for(auto & [key, value]: graph[u]) {
        for (auto &t: value){
            // cout << key << "\t inner time: " << t << endl;
#ifndef USING_SORTED_DATA
            if (window_size > 0) {
                if (min_tw <= t && t <= trans_time){
                    u_next.insert(key);
                    break; // In Scatter-Gather a single transsaction is enough
                }
            } else if (t <= trans_time){
                u_next.insert(key);
                break;
            }
#else
            if (t > trans_time) {
                break;
            } else if (min_tw <= t) {
                u_next.insert(key);
                // if (key != u)   u_next.insert(key);
                break;
            }
#endif
            // cout << "\t skipped!\n\n";
        } 
    }
    for(auto & [key, value]: graph[v]) {
        for (auto &t: value){
#ifndef USING_SORTED_DATA
            if (window_size > 0) {
                if (min_tw <= t && t <= trans_time){
                    // v_next.insert(key);
                    // V3
                    v_next_vec.push_back(key);
                    break; // In Scatter-Gather a single transsaction is enough
                }
            } else if (t <= trans_time){
                // v_next.insert(key);
                // V3
                v_next_vec.push_back(key);
                break;
            }
#else
            if (t > trans_time) {
                break;
            } else if (min_tw <= t) {
                if(debug)   v_next.insert(key);
                // V3
                v_next_vec.push_back(key);
                // if(key != v)    v_next_vec.push_back(key);
                break;
            }
#endif
        } 
    }
    
    // For debugging purposes
    if(debug){
        cout << "NORMAL V2: \n";
        cout << "U Next: \n";
        printSet(u_next);
        cout << "V Next: \n";
        printSet(v_next);
    }
    
    // vector<u_int64_t> v_next_vec(v_next.begin(), v_next.end());//private(w_prev)
    #pragma omp parallel for shared(u_next, patterns, scatter_gather_bins) 
    for(int i = 0; i < v_next_vec.size(); i++){
    // for(u_int64_t w: v_next_vec) {
    // for(u_int64_t w: v_next) {
        auto w = v_next_vec[i];
        if (w == u)     continue; // This skips scatter-gather from & to same account
        int intersection_count = 0;
        set<u_int64_t> w_prev;
        // w_prev.clear();
        for (auto &kv: r_graph[w]){     // Checking W-
            for (auto &t: kv.second) {
#ifndef USING_SORTED_DATA
                if (window_size > 0) {
                    if (min_tw <= t && t <= trans_time) {
                        // w_prev.insert(kv.first);
                        // V3
                        if (u_next.count(kv.first) > 0)     intersection_count++;
                        break;
                    }
                } else if (t <= trans_time) {
                    // w_prev.insert(kv.first);
                    // V3
                    if (u_next.count(kv.first) > 0)     intersection_count++;
                    break;
                } 
#else
                if (t > trans_time) {
                    break;
                } else if (min_tw <= t) {
                    if(debug)   w_prev.insert(kv.first);
                    // V3
                    if (u_next.count(kv.first))     intersection_count++;
                    // if (kv.first != w && u_next.count(kv.first))     intersection_count++;
                    break;
                }
#endif
            }
        } 
        if(debug){
            cout << "w_prev of vertex " << w << ": ";
            printSet(w_prev);
        }
        // if(int temp = static_cast<int>(numberIntersection(u_next, w_prev)); temp >= 2) {
        //     #pragma omp critical
        //     {
        //         patterns.push_back({test_edge.from, temp, w});
        //     }
        // }
        if (intersection_count >=2) {
            #pragma omp critical
            {
#ifdef DEBUG_SCATTER_GATHER
                patterns.push_back({test_edge.from, intersection_count, w});
#else
                // cout << "U Next: \n";
                // printSet(u_next);
                // cout << "V Next: \n";
                // printSet(v_next);
                // cout << "w_prev of vertex " << w << ": ";
                // printSet(w_prev);
                // std::cout<< "[1] transaction: "<< test_edge.from << "->" << test_edge.to << " with pattern: " << test_edge.from << "->"<< w <<endl;
                if(debug)   patterns.push_back({u, intersection_count, w});
                scatter_gather_bins[std::min(intersection_count, 30)]++;
#endif
            }
        }

    }

    
    // phase two
    // set<u_int64_t> u_prev, v_prev, w_next;
    unordered_set<u_int64_t> v_prev; 
    unordered_set<u_int64_t> u_prev; //, w_next;
    vector<u_int64_t> u_prev_vec;

    for(auto &kv: r_graph[u]){
        for(auto &t: kv.second){
#ifndef USING_SORTED_DATA
            if (window_size > 0) {
                if(min_tw <= t && t <= trans_time){
                    // u_prev.insert(kv.first);
                    // V3
                    u_prev_vec.push_back(kv.first);
                    break;
                }
            } else if (t <= trans_time){
                // u_prev.insert(kv.first);
                // V3
                u_prev_vec.push_back(kv.first);
                break;
            }
#else
            if (t > trans_time) {
                break;
            } else if (min_tw <= t) {
                u_prev.insert(kv.first);
                // V3
                u_prev_vec.push_back(kv.first);
                // if(kv.first != u)   u_prev_vec.push_back(kv.first);
                break;
            }
#endif
        }
    }

    for(auto &kv: r_graph[v]){
        for(auto &t: kv.second){
#ifndef USING_SORTED_DATA
            if (window_size > 0) {
                if(min_tw <= t && t <= trans_time){
                    v_prev.insert(kv.first);
                    break;
                }
            } else if (t <= trans_time){
                v_prev.insert(kv.first);
                break;
            }
#else
            if (t > trans_time) {
                break;
            } else if (min_tw <= t) {
                v_prev.insert(kv.first);
                // if(kv.first != v)   v_prev.insert(kv.first);
                break;
            }
#endif
        }
    }

    // For debugging purposes
    if(debug){
        cout << "U Prev: \n";
        printSet(u_prev);
        cout << "V Prev: \n";
        printSet(v_prev);
    }

    // vector<u_int64_t> u_prev_vec(u_prev.begin(), u_prev.end());//private(w_next)
    #pragma omp parallel for shared(patterns, v_prev, scatter_gather_bins)
    // for(u_int64_t w: u_prev_vec) {
    for(int i = 0; i < u_prev_vec.size(); i++){
    // for(u_int64_t w: u_prev) {
        // w_next.clear();
        unordered_set<u_int64_t> w_next;
        auto w = u_prev_vec[i];
        if (w == v) continue; // This skips scatter-gather from & to same account
        int intersection_count = 0;
        for(auto &kv: graph[w]) {   // Checking W+
            for(auto &t: kv.second) {
#ifndef USING_SORTED_DATA
                if (window_size > 0) {
                    if(min_tw <= t && t <= trans_time) {
                        // w_next.insert(kv.first);
                        // V3
                        if (v_prev.count(kv.first) > 0 )    intersection_count++;
                        break;
                    }
                } else if (t <= trans_time) {
                    // w_next.insert(kv.first);
                    // V3
                    if (v_prev.count(kv.first) > 0 )    intersection_count++;
                    break;
                }
#else
                if (t > trans_time) {
                    break;
                } else if (min_tw <= t) {
                    if(debug) w_next.insert(kv.first);
                    // V3
                    if (v_prev.count(kv.first))    intersection_count++;
                    // if (kv.first != w && v_prev.count(kv.first))    intersection_count++;
                    break;
                }
#endif   
            }
        }
      
        if(debug){
            cout << "w_next of vertex " << w << ": ";
            printSet(w_next);  
        }

        
        // if(int temp = static_cast<int>(numberIntersection( v_prev, w_next)); temp >=2 ) {
        //     #pragma omp critical
        //     {
        //         patterns.push_back({w, temp, test_edge.to});
        //     }
        // }
        if (intersection_count >= 2) {
            #pragma omp critical
            {
#ifdef DEBUG_SCATTER_GATHER
                patterns.push_back({w, intersection_count, test_edge.to});
#else
                // cout << "U Prev: \n";
                // printSet(u_prev);
                // cout << "V Prev: \n";
                // printSet(v_prev);
                // cout << "w_next of vertex " << w << ": ";
                // printSet(w_next);
                // std::cout<< "[2] transaction: "<< test_edge.from << "->" << test_edge.to << " with pattern: " << w << "->"<< test_edge.to <<endl;
                if(debug)   patterns.push_back({w, intersection_count, v});
                scatter_gather_bins[std::min(intersection_count, 30)]++;
#endif
            }
        }

    }
}

// Returns number of found cycles given max cycle length
int FindCycle(vector<unordered_map<u_int64_t, vector<long>>>& graph
    , int cycle_length
    , vector<u_int64_t> &path
    // , vector<unordered_set<u_int64_t>> &h
    // , vector<vector<u_int64_t>> &h
    , vector<vector<u_int64_t>> &found_cycles
    // , unordered_set<u_int64_t> &path_set
    , int depth
    , long trans_time
    , long window_size
    , int32_t* cycle_enumeration_bins
    )
{
#ifndef DEBUG_CYCLE_ENUM
    assert(cycle_enumeration_bins != nullptr);
#endif
    if(path[0] == path[1])      return 0; // Skipping circular transaction

    long min_tw = window_size > 0 ? trans_time - window_size : 0;
    assert(path.size() > 1);
    // EC1 initialize
    int k = path.size() - 1;

    // if (depth >= 5){
    //     cout << "Too deep??" << endl;
    //     return -1;
    // }
    // cout << "depth " << depth << endl;
    // for (auto a: path){
    //     cout << " -> " << a;
    // }
    // cout << endl;
    u_int64_t head = path[k];
    // EC2 path extension
    if (path.size() < cycle_length){

        for (auto& n: graph[head]){
            if(!Contains(&path[0], path.size() ,n.first)){
            // if(!path_set.count(n.first)){
                // if (h[head].count(n.first) == 0){
                // if (!Contains(&h[head][0], h[head].size(), n.first)){

                    bool extend_path = false;
                    // TODO: Add option of multiple paths = multiple cycles
                    for (auto &next_node_time: n.second){
                        // cout << min_tw << "\t" << next_node << "\t" << trans_time << endl;
#ifndef USING_SORTED_DATA
                        if (window_size > 0) {
                            if (min_tw <= next_node_time && next_node_time <= trans_time) {
                                // cout << min_tw << " - " << next_node << " - " << trans_time << endl;
                                extend_path = true;
                                break; // Will need to remove this for multiple path= multiple cycle
                            }
                        } else if (next_node_time <= trans_time) {
                            extend_path = true;
                            break;
                        }
#else
                        if (next_node_time > trans_time) {
                            break;
                        } else if (min_tw <= next_node_time) {
                            extend_path = true;
                            break;
                        }
#endif
                    }

                    if (extend_path) {
                        path.push_back(n.first);
                        // path_set.insert(n.first);
                        auto tmp = path.size();
                        // k++;
                        // head = path[k];
                        // cout << "Extended path with " << n.first << endl;
                        FindCycle(graph, cycle_length, path, found_cycles, depth+1, trans_time, window_size
                            , cycle_enumeration_bins
                        );
                        // assert(tmp == path.size());
                    }
                    
                // }
            }
            // if (path.size() == cycle_length){
            //     head = path[k];   
            //     break;
            // }
        }
    } 
    // else {
    //     cout << "reached max cycle length, skipped extending cycle\n";
    // }
    // cout << "end of recurssion? depth: " << depth << endl;
    // for (auto a: path){
    //     cout << " -> " << a;
    // }
    // cout << endl;

    // EC3 circuit confirmation -> runs when path cannot be extended
    bool cycle_found = false;
    for (auto &kv: graph[path.back()]){
        if (kv.first == path[0]) {
            for (auto &t: kv.second){
#ifndef USING_SORTED_DATA
                if(window_size > 0){
                    if (min_tw <= t && t <= trans_time){
                        cycle_found = true;
                        break;
                    }
                } else if (t <= trans_time){
                    cycle_found = true;
                    break;
                }
#else
                if (t > trans_time) {
                    break;
                } else if (min_tw <= t) {
                    cycle_found = true;
                    break;
                }
#endif
            }
        }
    }
    if (cycle_found) {
        #pragma omp critical
        {
#ifdef DEBUG_CYCLE_ENUM
            found_cycles.push_back(vector<u_int64_t>(path));
#else
            assert(path.size() < 11);
            // found_cycles.push_back(vector<u_int64_t>(path));
            cycle_enumeration_bins[path.size()]++;
#endif
        }
        // Debugging cycle found
        // cout << "[k = " << k << "] Cycle found: [" << path[0] << "->" <<path[1] << "] L=" << path.size()<< "\n";
        // for (auto a: path){
        //     cout << " -> " << a;
        // }
        // cout << endl;
    }
    // EC4 vertex closure
    // if (path.size() == 2) {
    //     cout << "Reached end of search condition??\n";
    //     return found_cycles.size();
    // }

    // h[path.back()].clear();
    // if (k != 1){
    //     h[path[k-1]].insert(path.back());
    // }    
    // h[path[k-1]].push_back(path.back());
    // k--;
    // path_set.erase(path.back());
    path.pop_back();
    // cout << "leaving depth " << depth << endl;
    // for (auto a: path){
    //         cout << " -> " << a;
    //     }
    //     cout << endl;
    // EC5 advance initial vertex -> NOT NEEDED


    // EC6 terminate 
    return found_cycles.size();
}

bool Contains(vector<u_int64_t>& v, u_int64_t a)
{
    for (auto &t: v){
        if (t == a)     return true;
    }
    return false;
    // return count(v.begin(), v.end(), a) > 0;
}

