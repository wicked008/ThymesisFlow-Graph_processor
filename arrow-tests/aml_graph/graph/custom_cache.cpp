#include "custom_cache.h"

#include <omp.h>

// Source: https://pcg-random.org/posts/bounded-rands.html#debiased-modulo-once-javas-method
int bounded_rand_mask(int range) {
    // int mask = ~int(0);
    // --range;
    // mask >>= __builtin_clz(range|1);
    // uint32_t x;
    // do {
    //     x = rand() & mask;
    // } while (x > range);
    // return x;
    return rand() % range;
}


CacheLineSmall::CacheLineSmall()
{
    this->byte_size = 0;
    this->read_count_a = 0;
    this->vertices = std::vector<u_int64_t>();
}

CacheLineSmall::CacheLineSmall(std::vector<u_int64_t> &vertices, int byte_size)
{
    this->vertices = vertices;
    this->byte_size = byte_size;
    this->read_count_a = 1;
}

int CacheLineSmall::ReadLine(std::vector<u_int64_t> &out)
{
    std::shared_lock lock(this->mutex_);
    // std::unique_lock lock(this->mutex_);
    // assert(this->byte_size > 0);
    // if(this->byte_size != 0){
        out = this->vertices;
    // }
    return this->read_count_a++;
}

void CacheLineSmall::WriteLine(std::vector<u_int64_t> &vertices)
{
    std::unique_lock lock(this->mutex_);
    // if(vertices.empty()){
    //     this->byte_size = 0;
    // } else {
        this->vertices = vertices;
        this->byte_size = vertices.size();
    // }
    // assert(this->byte_size > 0);
    
    this->read_count_a = 1;
}

CacheLine::CacheLine(int start_size)
{
    this->vertices = std::vector<u_int64_t>(); 
    this->timestamps = std::vector<std::vector<int64_t>>();
    // this->read_count = 1;
    this->read_count_a = 1;
    this->byte_size = 0;
}


CacheLine::CacheLine(std::vector<u_int64_t> &vertices, std::vector<std::vector<int64_t>>& times, int byte_size)
{
    this->byte_size = byte_size;
    this->vertices = vertices;
    this->timestamps = times;
    this->read_count_a = 1;
}

// For "approximate" reads without timestamps 
int CacheLine::ReadLine(std::vector<u_int64_t> &out)
{
    // Deep copies made
    std::shared_lock lock(this->mutex_);
    // std::unique_lock lock(this->mutex_);

    // assert(this->byte_size > 0);
    // if(this->byte_size != 0){
        out = this->vertices;
    // }
    // this->read_count++;
    return this->read_count_a++;
}

// For "exact" reads with timestamps 
int CacheLine::ReadLine(std::vector<u_int64_t> &out, std::vector<std::vector<int64_t>> &out_times)
{
    // assert(!this->timestamps.empty());
    // BUG: Eventhough the line is empty it's still being called
    // CAUSE: TBD
    // if(this->timestamps.empty()){
    //     std::cout << this->vertices.size() << " cache line empty??\n" ;
    // }
    // Deep copies made
    std::shared_lock lock(this->mutex_);
    // std::unique_lock lock(this->mutex_);

    // assert(this->byte_size > 0);
    // if(this->byte_size != 0){
        out = this->vertices;
        out_times = this->timestamps;
    // }
    // std::unique_lock lock(this->mutex_);
    // this->read_count++;
    return this->read_count_a++;
}

// For "approximate" writes without timestamps
void CacheLine::WriteLine(const u_int64_t *vertices, int size)
{
    std::unique_lock lock(this->mutex_);
    this->vertices = std::vector<u_int64_t>(vertices, vertices+size);
    // this->read_count = 1;
    this->read_count_a = 1;
}

void CacheLine::WriteLine(std::vector<u_int64_t> &vertices)
{
    // Deep copies made
    std::unique_lock lock(this->mutex_);
    // assert(!vertices.empty());
    this->vertices = vertices;
    this->byte_size = vertices.size() + 1;
    // this->read_count = 1;
    this->read_count_a = 1;
}
// For "exact" writes with timestamps 
int CacheLine::WriteLine(std::vector<u_int64_t> &vertices, std::vector<std::vector<int64_t>> &times)
{
    // Deep copies made
    std::unique_lock lock(this->mutex_);
    // assert(!vertices.empty());
    int byte_size = vertices.size() + 1;
    // if(vertices.size() != 0){
        this->vertices = vertices;
        this->timestamps = std::vector<std::vector<int64_t>>();
        for(auto &a_time_list: times){
            byte_size += a_time_list.size();
            this->timestamps.emplace_back(a_time_list);
        }
        // this->timestamps = times;
    // }
    // this->read_count = 1;
    this->read_count_a = 1;
    this->byte_size = byte_size;
    return byte_size;
}


/* ************************************************************************* */
CacheCounter::CacheCounter()
{
    this->frequency_counter = std::list<int>(1,1);
    this->vertices_2d_dll.emplace_back(std::list<u_int64_t>());
}
bool CacheCounter::PopFront(u_int64_t &result)
{
    std::unique_lock lock(this->mutex_);
    u_int64_t ejected_vertex;
    auto vertices_dll_it = this->vertices_2d_dll.begin();
    int i = 0;
    for(auto &a_dll: this->vertices_2d_dll){
        if(!a_dll.empty()){
            result = a_dll.back();
            a_dll.pop_back();
            if(a_dll.empty()){
                // std::cout << "Empty after PopFront in CacheCounter\n\n";
                auto freq_dll_it = this->frequency_counter.begin();
                advance(freq_dll_it, i);
                this->frequency_counter.erase(freq_dll_it);
                auto vertices_dll_it = this->vertices_2d_dll.begin();
                advance(vertices_dll_it, i);
                this->vertices_2d_dll.erase(vertices_dll_it);
            }
            this->vertices_count.erase(result);
            return true;
        }
        i++;
    }
    std::cout << "Impossible to reject nothing! Bad implementation!!!\n";
    return false;
}

void  CacheCounter::PushFront(u_int64_t vertex)
{
    std::unique_lock lock(this->mutex_);
    if(this->frequency_counter.front() != 1){
        this->frequency_counter.push_front(1);
        this->vertices_2d_dll.emplace_front();
    }
    this->vertices_2d_dll.front().push_front(vertex);
    this->vertices_count[vertex] = 1;
}

int CacheCounter::Increment(u_int64_t vertex, int current_count_)
{
    std::unique_lock lock(this->mutex_);
    // assert(this->vertices_count.count(vertex));
    // ++this->vertices_count[vertex];
    // if(current_count+1 != this->vertices_count[vertex]){
    //     std::cout << "\nProbably node is not in correct place " << current_count+1 << " != "
    //     << this->vertices_count[vertex] << std::endl;
    // }
    
    // if(this->in_progress.count(vertex)) return true;
    // this->in_progress.insert(vertex);
    // Move this block to a new funtion for clean code
    // std::cout << "inside increment: " << vertex << ": " << current_count_ << " ... " << this->vertices_count[vertex] << std::endl;
    // if(current_count_ != this->vertices_count[vertex])    return this->vertices_count[vertex];

    bool freq_found = false;
    auto freq_counter_it = this->frequency_counter.begin();
    auto vertices_dll_it = this->vertices_2d_dll.begin();
    bool gap_exists = false;
    bool found_node = false;
    bool found_count = false;
    int new_count = this->vertices_count[vertex] + 1;
    assert(new_count == this->vertices_count[vertex]+1);
    // // For debugging to ensure the node is where it should be
    // int i = 0, j = 0;
    // for(auto &a_dll: this->vertices_2d_dll){
    //     j = 0;
    //     for(auto b: a_dll){
    //         if(b == vertex)
    //         {
    //             // assert(*freq_counter_it == current_count);
    //             found_node = true;
    //             if (*freq_counter_it != this->vertices_count[vertex])
    //             {
    //                 std::cout << omp_get_thread_num() << ") Found wrongly at "  << i << "-" << j;
    //                 std::cout << " " << *freq_counter_it << " instead of freq " << this->vertices_count[vertex] << std::endl;
    //             }}
    //         j++;
    //     }
    //     freq_counter_it++;
    //     i++;
    // }
    // freq_counter_it = this->frequency_counter.begin();
    // assert(found_node);
    // found_node = false;


    // std::cout << "\n\nStarting with increment \n";
    // Finding the DLL that holds the node
    for(auto count: this->frequency_counter){
        // if (count < current_count){
        // if (*freq_counter_it < current_count){
            // freq_counter_it++;
            // vertices_dll_it++;
        // } else 
        if (count == this->vertices_count[vertex]){
        // } else if (*freq_counter_it == current_count){
            // freq count position found! Break from the loop and continue else where
            gap_exists = false;
            found_count = true;
            break;
        } 
        freq_counter_it++;
        vertices_dll_it++;
        // else {    // DLL with count was removed
        //     gap_exists = true;
        //     std::cout << vertex << "] Pauze here for a second! From thread: " << omp_get_thread_num() << "\n";
        //     std::cout << "error in justification!!!\nLeft must be larger:\t";
        //     // std::cout << count << ">=?" << current_count << std::endl;
        //     break;
        // }
    }

    // // Debugging to see where the node is as it was not found in correct DLL
    // if(gap_exists){
    //     std::cout << "\nWasn't able to find the correct count\n";
    //     i = 0, j = 0;
    //     for(auto &a_dll: this->vertices_2d_dll){
    //         j = 0;
    //         for(auto b: a_dll){
    //             if(b == vertex)
    //             {
    //                 std::cout << "Found at "  << i << "-" << j << std::endl;
    //             }
    //             j++;
    //         }
    //         i++;
    //     }
    //     std::cout << "Was the node in the wrong place?\n\n";
    // }

    assert(*freq_counter_it == this->vertices_count[vertex]);
    std::list<u_int64_t> &vertices_list = *vertices_dll_it;
    auto vertices_list_it = vertices_list.begin();
    for(auto a_vertex: vertices_list){
        if(a_vertex == vertex){
            found_node = true;
            vertices_list_it = vertices_list.erase(vertices_list_it);   // Removal from DLL
            if(vertices_list.empty()){
                // std::cout << "About to eject an empty list?\n";
                freq_counter_it = this->frequency_counter.erase(freq_counter_it);
                vertices_dll_it = this->vertices_2d_dll.erase(vertices_dll_it); // Removal of empty DLL
            } else {
                freq_counter_it++;
                vertices_dll_it++;
            }
            if(vertices_dll_it == this->vertices_2d_dll.end()){
                this->frequency_counter.push_back(new_count);
                this->vertices_2d_dll.emplace_back();
                this->vertices_2d_dll.back().push_front(vertex);      // Insertion in new DLL at the back
            } else {
                if((*freq_counter_it) == new_count){
                    // std::cout << "Pushing into correct DLL?\n";
                    (*vertices_dll_it).push_front(vertex);      // Insertion in existing DLL
                // } else if ((*freq_counter_it) > new_count){        // Insertion of new DLL in the middle
                } else {        // Insertion of new DLL in the middle
                    // std::cout << "Is the new list being pushed in the correct place??\n";
                    assert((*freq_counter_it) > new_count);
                    this->frequency_counter.insert(freq_counter_it, new_count);
                    this->vertices_2d_dll.emplace(vertices_dll_it, std::list<u_int64_t>());
                    vertices_dll_it--;
                    (*vertices_dll_it).push_front(vertex);
                } 
                // else {    // This should not be possible!!!
                //     assert((*freq_counter_it) < new_count);
                //     std::cout << "Impossible to reach here logically!\n";
                // }
            }
            break;
        }
        vertices_list_it++;
    }

    // // Debugging to see if node is placed in the correct DLL
    // freq_counter_it = this->frequency_counter.begin();
    // found_node = false;
    // bool wrong_place = false;
    // i = 0;
    // for(auto &a_dll: this->vertices_2d_dll){
    //     j = 0;
    //     for(auto b: a_dll){
    //         if(b == vertex)
    //         {
    //             // assert(*freq_counter_it == new_count);
    //             found_node = true;
    //             if (*freq_counter_it != new_count)  wrong_place = true;
    //             // std::cout << omp_get_thread_num() << ") Found at "  << i << "-" << j << std::endl;
    //         }
    //         j++;
    //     }
    //     freq_counter_it++;
    //     i++;
    // }
    // assert(!wrong_place);
    // // Debugging if suspect not is in the wrong place
    // bool new_found = false;
    // if(!found_node || gap_exists){
    //     i = 0, j = 0;
    //     for(auto &a_dll: this->vertices_2d_dll){
    //         j = 0;
    //         for(auto b: a_dll){
    //             if(b == vertex)
    //             {
    //                 new_found = true;
    //                 std::cout << "Found at "  << i << "-" << j << std::endl;
    //             }
    //             j++;
    //         }
    //         i++;
    //     }
    //     assert(new_found);
    // }

    assert(found_node);
    // if(!found_node){
    //     std::cout << "Node inserted in wrong location!\n";
    // }
    // this->in_progress.erase(vertex);
    return ++this->vertices_count[vertex];
}

void CacheCounter::PrintCounterStats()
{
    int total_count = 0;
    auto freq_counter_it = this->frequency_counter.begin();
    auto vertices_dll_it = this->vertices_2d_dll.begin();
    assert(this->frequency_counter.size() == this->vertices_2d_dll.size());
    std::cout << "\tFreq count \t\t" << "num vertices" << std::endl;
    for(auto freq: this->frequency_counter){
        std::cout << "\t" << freq << "\t\t" << (*vertices_dll_it).size() << std::endl;
        total_count += (*vertices_dll_it).size();
        vertices_dll_it++;
    }
    std::cout << total_count << std::endl;
}
/* ************************************************************************* */

// CustomCache::CustomCache(int num_cache_entries)
// {
//     this->size = num_cache_entries;
//     this->num_used = 0;
//     this->cacheline_in_use = std::vector<bool>(num_cache_entries);
//     this->read_count = std::vector<int>(num_cache_entries);
//     this->source_vertex = std::vector<u_int64_t>(num_cache_entries);
//     this->target_vertices = std::vector<CacheLine>(num_cache_entries);

//     this->frequency_counters = std::make_shared<CacheCounter>();
//     this->use_cacheline_small = false;
//     // this->vertices_dll.push_front(std::list<u_int64_t>());
//     // this->freq_counter.push_front(1);
// }

CustomCache::CustomCache(bool use_cacheline_small)
{
    // this->size = num_cache_entries;
    this->use_cluster = true;
    if(use_cacheline_small){
        this->size = 1*2*4096;
        this->size_zeros = this->size * 1;
    } else {
        this->size = 1*1*4096;
        this->size_zeros = this->size * 2;
    }
    this->num_used = 0;
    this->frequency_counters = std::make_shared<CacheCounter>();
    this->use_cacheline_small = use_cacheline_small;
    this->target_vertices_s = std::vector<CacheLineSmall>(this->size);
    this->target_vertices = std::vector<CacheLine>(this->size);
    this->ejection_mode = EjectionMode::LFU_LRU;

    this->frequency_counters = std::make_shared<CacheCounter>();
    // this->frequency_counters_zeros = std::make_shared<CacheCounter>();
 
    this->cluster_freq_counter = std::vector<CacheCounter>(8);
    this->cluster_cache = std::vector<std::unordered_map<u_int64_t, CacheLine>>(8);
    this->cluster_s_cache = std::vector<std::unordered_map<u_int64_t, CacheLine>>(8);
    this->cluster_zero_vertices_set = std::vector<std::unordered_set<u_int64_t>>(8);
    this->cluster_zero_vertices_list = std::vector<std::list<u_int64_t>>(8);
    this->cluster_size_used = std::vector<int>(8);
    this->cluster_zero_size_used = std::vector<int>(8);
}

CustomCache::CustomCache(bool use_cacheline_small, int new_size)
{
    // this->size = num_cache_entries;
    this->use_cluster = true;
    if(use_cacheline_small){
        this->size = new_size;
        this->size_zeros = this->size * 1;
    } else {
        this->size = new_size;
        this->size_zeros = this->size * 2;
    }
    this->num_used = 0;
    this->frequency_counters = std::make_shared<CacheCounter>();
    this->use_cacheline_small = use_cacheline_small;
    this->target_vertices_s = std::vector<CacheLineSmall>(this->size);
    this->target_vertices = std::vector<CacheLine>(this->size);
    this->ejection_mode = EjectionMode::LFU_LRU;

    this->frequency_counters = std::make_shared<CacheCounter>();
    // this->frequency_counters_zeros = std::make_shared<CacheCounter>();
 
    this->cluster_freq_counter = std::vector<CacheCounter>(8);
    this->cluster_cache = std::vector<std::unordered_map<u_int64_t, CacheLine>>(8);
    this->cluster_s_cache = std::vector<std::unordered_map<u_int64_t, CacheLine>>(8);
    this->cluster_zero_vertices_set = std::vector<std::unordered_set<u_int64_t>>(8);
    this->cluster_zero_vertices_list = std::vector<std::list<u_int64_t>>(8);
    this->cluster_size_used = std::vector<int>(8);
    this->cluster_zero_size_used = std::vector<int>(8);
}

CustomCache::CustomCache(const CustomCache& old)
{
    this->size = old.size;
    this->size_zeros = old.size_zeros;
    this->num_used = 0;
    this->zeroes_used = 0;
    this->capacity = old.capacity;
    this->byte_size = 0;
    this->use_cacheline_small = old.use_cacheline_small;
    if(this->use_cacheline_small){
        this->target_vertices_s = std::vector<CacheLineSmall>(this->size);
    } else {
        this->target_vertices = std::vector<CacheLine>(this->size);
   }
   this->ejection_mode = old.ejection_mode;
   this->frequency_counters = std::make_shared<CacheCounter>();
    //    this->frequency_counters_zeros = std::make_shared<CacheCounter>();
    this->use_cluster = old.use_cluster;
    this->cluster_freq_counter = std::vector<CacheCounter>(8);
    this->cluster_cache = std::vector<std::unordered_map<u_int64_t, CacheLine>>(8);
    this->cluster_s_cache = std::vector<std::unordered_map<u_int64_t, CacheLine>>(8);
    this->cluster_zero_vertices_set = std::vector<std::unordered_set<u_int64_t>>(8);
    this->cluster_zero_vertices_list = std::vector<std::list<u_int64_t>>(8);
    this->cluster_size_used = std::vector<int>(8);
    this->cluster_zero_size_used = std::vector<int>(8);
}

bool CustomCache::Read(u_int64_t vertex, std::vector<u_int64_t> &out)
{
    if(this->size == 0) return false;
    std::shared_lock lock(this->mutex_);
    
    if(this->use_cluster){
        int cluster_index = vertex % 8;
        if(this->cluster_zero_vertices_set[cluster_index].count(vertex)){
            return true;
        } else{
            if (auto it = this->cluster_s_cache[cluster_index].find(vertex); it != this->cluster_s_cache[cluster_index].end()){
                int new_cnt = it->second.ReadLine(out);
                // std::cout << "Increasing count: " << vertex << ": " << new_cnt << std::endl;
                int a_temp = this->cluster_freq_counter[cluster_index].Increment(vertex, new_cnt);
                // if(a_temp != it->second.read_count_a)   
                //     std::cout << "counter mismatch " << vertex << ": " << a_temp << " .. " << it->second.read_count_a << std::endl;
                return true;
            } 
        }

        return false;
    }

    // std::unique_lock lock(this->mutex_);
    // if(this->cache_hash.count(vertex) != 0){
    //     int old_cnt = this->cache_hash[vertex].ReadLine(out);
    //     this->frequency_counters->Increment(vertex, old_cnt);
    //     return true;
    // } 
    // assert(this->use_cacheline_small);
    // std::cout << omp_get_thread_num() << " R ENTER \tP \t" << this << std::endl;
    // bool write_in_progress = false;
#if defined USE_HASHMAP
    // if(this->cache_hash_s.count(vertex) != 0){
    if(this->zero_vertices_set.count(vertex)){
        // this->frequency_counters_zeros->Increment(vertex, -1);   // TODO: Modification needed!
        return true;
    } else{
        if (auto it = this->cache_hash_s.find(vertex); it != this->cache_hash_s.end()){
            // int d_cnt = this->cache_hash_s[vertex].read_count_a;
            // int old_cnt = this->cache_hash_s[vertex].ReadLine(out);
            int new_cnt = it->second.ReadLine(out);
            // std::cout << "Increasing count: " << vertex << ": " << new_cnt << std::endl;
            if(this->ejection_mode == EjectionMode::LFU_LRU){
                int a_temp = this->frequency_counters->Increment(vertex, new_cnt);
                // if(a_temp != it->second.read_count_a)   
                //     std::cout << "counter mismatch " << vertex << ": " << a_temp << " .. " << it->second.read_count_a << std::endl;
                // std::thread t1([&](){
                //     this->frequency_counters->Increment(vertex, old_cnt);
                // });
                // // t1.detach();
                // t1.join();
            }
            // std::cout << "R \tEXIT \tP(t) \t" << this << std::endl;
            return true;
        } 
    }
#elif defined USE_LIST
    if(this->index_map.count(vertex) != 0){
        int old_cnt = this->target_vertices_s[this->index_map[vertex]].ReadLine(out);
        if(this->ejection_mode == EjectionMode::LFU_LRU){
            write_in_progress = this->frequency_counters->Increment(vertex, old_cnt);
        }
        return true;
    }
#endif 
    // std::cout << "R \tEXIT \tP(f) \t" << this << std::endl;
    return false;
}


// This Method makes use of the DLL counter and vertices for "faster(?)" runtime 
bool CustomCache::Read(u_int64_t vertex, std::vector<u_int64_t> &out, std::vector<std::vector<int64_t>> &out_times)
{
    if(this->size == 0) return false;
    std::shared_lock lock(this->mutex_);

    if(this->use_cluster){
        int cluster_index = vertex % 8;
        if(this->cluster_zero_vertices_set[cluster_index].count(vertex)){
            return true;
        } else {
            if (auto it = this->cluster_cache[cluster_index].find(vertex); it != this->cache_hash.end()){
                int new_cnt = it->second.ReadLine(out, out_times);
                // std::cout << "Increasing count: " << vertex << ": " << new_cnt << std::endl;
                if(this->ejection_mode == EjectionMode::LFU_LRU){

                    int a_temp = this->cluster_freq_counter[cluster_index].Increment(vertex, new_cnt);
                    // if(a_temp != it->second.read_count_a)   
                    //     std::cout << "counter mismatch " << vertex << ": " << a_temp << " .. " << it->second.read_count_a << std::endl;
                }
                // std::cout << "R \tEXIT \tF(t) \t" << this << std::endl;
                return true;
            }
        }
        return false;
    }

    // std::unique_lock lock(this->mutex_);
    // std::cout << omp_get_thread_num() << " R ENTER \tF \t" << this << std::endl;
    // bool write_in_progress = false;
#if defined USE_HASHMAP
    // if(this->cache_hash.count(vertex)){
    if(this->zero_vertices_set.count(vertex)){
        return true;
    } else {
        if (auto it = this->cache_hash.find(vertex); it != this->cache_hash.end()){
            // int d_cnt = this->cache_hash[vertex].read_count_a;
            // int old_cnt = this->cache_hash[vertex].ReadLine(out, out_times);
            int new_cnt = it->second.ReadLine(out, out_times);
            // std::cout << "Increasing count: " << vertex << ": " << new_cnt << std::endl;
            if(this->ejection_mode == EjectionMode::LFU_LRU){

                int a_temp = this->frequency_counters->Increment(vertex, new_cnt);
                // if(a_temp != it->second.read_count_a)   
                //     std::cout << "counter mismatch " << vertex << ": " << a_temp << " .. " << it->second.read_count_a << std::endl;
                // std::thread t1([&](){
                //     this->frequency_counters->Increment(vertex, old_cnt);
                // });
                // // t1.detach();
                // t1.join();

            }
            // std::cout << "R \tEXIT \tF(t) \t" << this << std::endl;
            return true;
        }
    }
#elif defined USE_LIST
    if(this->index_map.count(vertex)){
        int old_cnt = this->target_vertices[this->index_map[vertex]].ReadLine(out, out_times);
        if(this->ejection_mode == EjectionMode::LFU_LRU){
            write_in_progress = this->frequency_counters->Increment(vertex, old_cnt);
        }
        return true;
    }
#endif
    // std::cout << "R \tEXIT \tF(f) \t" << this << std::endl;
    return false;
}


// Reading is done O(n) time
bool CustomCache::Read1(u_int64_t vertex, std::vector<u_int64_t> &out)
{
    return this->Read(vertex, out);
    for(int i = 0; i < this->size; ++i){
        if(this->source_vertex[i] == vertex){
            if(this->cacheline_in_use[i]){
                this->target_vertices[i].ReadLine(out);
                this->read_count[i]++;
                return true;
            }
        }
    }
    return false;
}

// This method can call different algorithm methods for replacement
void CustomCache::Write(u_int64_t vertex, const u_int64_t *out_vertices, int size, std::vector<u_int64_t>& output)
{
    if(this->use_cluster){
        std::cout << "NOT IMPLEMENTED YET!!!\n\n";
        return;
    }

    if(this->size == 0) return;
    this->WriteHash(vertex, out_vertices, size, output);
    return;

    // make sure that you are not writing duplicate entries
    // no safe guard implemented
    auto index = this->LFU1();
    this->source_vertex[index] = vertex;
    this->target_vertices[index].WriteLine(out_vertices, size);
    this->cacheline_in_use[index] = true;
    this->read_count[index] = 1;
    output = std::vector<u_int64_t>(out_vertices, out_vertices+size);
}

void CustomCache::Write(u_int64_t vertex, std::vector<u_int64_t> &vertices)
{
    if(this->size == 0) return;
    std::unique_lock lock(this->mutex_);
    // Clustered cache can only use LFU_LRU (cachelines) and FIFO (zeros)
    if(this->use_cluster){
        int cluster_index = vertex % 8;
        if(this->cluster_zero_vertices_set[cluster_index].count(vertex)){
            return;
        } else {
            if (auto it = this->cluster_s_cache[cluster_index].find(vertex); it != this->cluster_s_cache[cluster_index].end()){
                return;
            }
        }
        if(!vertices.empty()){
            this->LFU_LRU(cluster_index);
            this->cluster_freq_counter[cluster_index].PushFront(vertex);
        } else {
            this->FIFO(cluster_index);
            this->cluster_zero_vertices_list[cluster_index].push_front(vertex);
            this->cluster_zero_vertices_set[cluster_index].insert(vertex);
            this->cluster_zero_size_used[cluster_index]++;
            this->byte_size += 1;
            // this->zeroes_used++;
            this->zero_count++;
            return;
        }

        this->cluster_s_cache[cluster_index][vertex].WriteLine(vertices);
        this->byte_size += (vertices.size() + 1 );
        this->cluster_size_used[cluster_index]++;
        this->num_used++;
        return;
    }

    // std::cout << omp_get_thread_num() << " W Enter \tP \t" << this << std::endl; 
#if defined USE_HASHMAP
    // if(this->cache_hash_s.count(vertex) != 0){
    if(this->zero_vertices_set.count(vertex)){
        // assert(this->cache_hash_s.count(vertex) == 0);
        return;
    } else {
        if (auto it = this->cache_hash_s.find(vertex); it != this->cache_hash_s.end()){
            // assert(this->cache_hash_s[vertex].byte_size == vertices.size()*8);
            // assert(it->second.byte_size == vertices.size()*8);
            // std::cout << "W \tExit \tP(f) \t" << this << std::endl; 
            return;
        }
    }
#elif defined USE_LIST
    if(this->index_map.count(vertex) != 0){
        assert(this->target_vertices_s[this->index_map[vertex]].byte_size == vertices.size()*8);
        return;
    }
#endif

    // if(vertices.size() == 0)    this->zero_count++;

    int removed_index = -1;
    switch(this->ejection_mode){
        case EjectionMode::LFU_LRU:
            if(!vertices.empty()){
                removed_index = this->LFU_LRU();
                this->frequency_counters->PushFront(vertex);
            } else {
                removed_index = this->FIFO(true);
                this->zero_vertices_list.push_front(vertex);
                this->zero_vertices_set.insert(vertex);
                // assert(this->cache_hash_s.count(vertex) == 0);
                this->zeroes_used++;
                return;
            }
            break;
        case EjectionMode::RANDOM:
            this->RandomEject();
            this->vertices_list.push_front(vertex);
            break;
        case EjectionMode::LRU:
            this->FIFO(false);
            this->vertices_list.push_front(vertex);
            break;
        case DEFAULT:
            std::cout << "This would point to LFU only\n";
            break;
        default:
            std::cout << "Must set enum correctly!!!\n";
            break;
    }

#if defined USE_HASHMAP
    // this->cache_hash[vertex].WriteLine(vertices);   
    assert(this->use_cacheline_small);
    // Here a new cacheline is created, is the bug from here??!!
    // this->cache_hash_s[vertex] = CacheLineSmall(vertices, vertices.size()*8);
    this->cache_hash_s[vertex].WriteLine(vertices);
#elif defined USE_LIST
    // assert(removed_index >= 0);
    this->index_map[vertex] = removed_index;
    this->target_vertices_s[this->index_map[vertex]].WriteLine(vertices);
#endif

    assert(this->byte_size >= 0); 
    this->byte_size += vertices.size() * 8;  
    assert(this->byte_size >= 0);
    this->num_used++;
    // std::cout << this->byte_size << std::endl;
    // std::cout << "W \tExit \tP(t) \t" << this << std::endl; 
}

// Write function for gRPC that writes to hash map
void CustomCache::Write(u_int64_t vertex, std::vector<u_int64_t> &vertices, std::vector<std::vector<int64_t>>& times)
{
    // if(vertices.size() == 0)    this->zero_count++;
    if(this->size == 0) return;
    std::unique_lock lock(this->mutex_);

    if(this->use_cluster){
        int cluster_index = vertex % 8;
        if(this->cluster_zero_vertices_set[cluster_index].count(vertex)){
            assert(vertices.size() == 0);
            return;
        } else {
            if (auto it = this->cluster_cache[cluster_index].find(vertex); it != this->cluster_cache[cluster_index].end()){
                // assert(this->cache_hash[vertex].byte_size == byte_size);
                // assert(it->second.byte_size == byte_size);
                // std::cout << "W \tExit \tF(f) \t" << this << std::endl; 
                return;
            } 
        }

        int new_byte_size = 0;
        if(!vertices.empty()){
            assert(this->cluster_zero_vertices_set[cluster_index].count(vertex) == 0);
            this->LFU_LRU(cluster_index);
            this->cluster_freq_counter[cluster_index].PushFront(vertex);
        } else {
            this->FIFO(cluster_index);
            this->cluster_zero_vertices_set[cluster_index].insert(vertex);
            this->cluster_zero_vertices_list[cluster_index].push_front(vertex);
            this->cluster_zero_size_used[cluster_index]++;
            this->zero_count++;
            this->byte_size += 1;
            // this->zeroes_used++;
            // assert(this->cache_hash.count(vertex) == 0);
            return;
        }

        new_byte_size = this->cluster_cache[cluster_index][vertex].WriteLine(vertices, times);

        assert(this->byte_size >= 0); 
        this->byte_size += new_byte_size;
        this->cluster_size_used[cluster_index]++;
        this->num_used++;
        return;
    }

    // std::cout << omp_get_thread_num() << " W Enter \tF \t" << this << std::endl; 
#if defined USE_HASHMAP
    // if(this->cache_hash.count(vertex) != 0){
    if(this->zero_vertices_set.count(vertex)){
        assert(vertices.size() == 0);
        return;
    } else {
        if (auto it = this->cache_hash.find(vertex); it != this->cache_hash.end()){
            // assert(this->cache_hash[vertex].byte_size == byte_size);
            // assert(it->second.byte_size == byte_size);
            // std::cout << "W \tExit \tF(f) \t" << this << std::endl; 
            return;
        } 
    }
#elif defined USE_LIST
    if(this->index_map.count(vertex) != 0){
        assert(this->target_vertices[this->index_map[vertex]].byte_size == byte_size);
        return;
    }
#endif
    // {
    //     // std::cout << this->cache_hash[vertex].read_count_a << " ]Trying to write a line that already is in cache by others " << 
    //     //     this->cache_hash[vertex].byte_size << std::endl;
    //     return;
    // }
    int new_byte_size = 0;
    int removed_index = -1;
    switch(this->ejection_mode){
        case EjectionMode::LFU_LRU:
            if(!vertices.empty()){
                assert(this->zero_vertices_set.count(vertex) == 0);
                removed_index = this->LFU_LRU();
                this->frequency_counters->PushFront(vertex);
            } else {
                removed_index = this->FIFO(true);
                this->zero_vertices_set.insert(vertex);
                this->zero_vertices_list.push_front(vertex);
                this->zeroes_used++;
                // assert(this->cache_hash.count(vertex) == 0);
                return;
            }
            break;
        case EjectionMode::RANDOM:
            this->RandomEject();
            this->vertices_list.push_front(vertex);
            break;
        case EjectionMode::LRU:
            this->FIFO(false);
            this->vertices_list.push_front(vertex);
            break;
        case DEFAULT:
            std::cout << "This would point to LFU only\n";
            break;
        default:
            std::cout << "Must set enum correctly!!!\n";
            break;
    }
#if defined USE_HASHMAP
    // New cacheline created, bug from here??!!
    // this->cache_hash[vertex] = std::make_shared<CacheLine>(0);
    new_byte_size = this->cache_hash[vertex].WriteLine(vertices, times);
#elif defined USE_LIST
    assert(removed_index >= 0);
    this->index_map[vertex] = removed_index;
    this->target_vertices[this->index_map[vertex]].WriteLine(vertices, times, byte_size);
#endif

    assert(this->byte_size >= 0); 
    this->byte_size += new_byte_size;
    this->num_used++;
    assert(this->byte_size >= 0);
    
    // std::cout << "W \tExit \tF(t) \t" << this << std::endl; 
    // this->vertices_dll.front().push_front(vertex);
}

// Untested function
void CustomCache::WriteHash(u_int64_t vertex, const u_int64_t *out_vertices, int size, std::vector<u_int64_t>& output)
{
    // make sure that you are not writing duplicate entries
    // no safe guard implemented
    std::unique_lock lock(this->mutex_);
    // To avoid multiple writes due to duplicate read misses
    // But reduces performance for SG even further
    // if(this->cache_hash.count(vertex) != 0) {
    //     this->cache_hash[vertex].ReadLine(output);
    //     return;
    // }
    this->LFU_LRU();
    // assert(this->read_count_hash.count(vertex) == 0);
    // assert(this->cache_hash.count(vertex) == 0);
    // this->read_count_hash[vertex] = 1;
    this->cache_hash[vertex].WriteLine(out_vertices, size);
    output = std::vector<u_int64_t>(out_vertices, out_vertices+size);
    assert(this->cache_hash.size() <= this->size);
}

// This naive version returns least frequent index in O(n) time
// This doesn't handle LRU in case of a tie
int CustomCache::LFU1()
{
    int min_freq = INT32_MAX;
    int min_index;
    if(this->num_used < this->size){
        min_index = this->num_used++;
        // std::cout << "filling cache for first time\t\t" << this->num_used << std::endl;
    } else {
        for(int i = 0; i < this->size; ++i){
            if(this->read_count[i] < min_freq){
                min_freq = this->read_count[i];
                min_index = i;
            }
        }
        // std::cout << "Ejecting cache index:\t\t" << min_index << " with freq\t\t" << min_freq << std::endl;
    }
    this->cacheline_in_use[min_index] = false;
    this->read_count[min_index] = 0;
    return min_index;
}

// Implement this to make writes in O(1) time 
// Return the ejected vertex, -1 if nothing is ejected (later add safety for int over flow, int != u_int64_t)
int CustomCache::LFU_LRU()
{
    // std::unique_lock lock(this->mutex_);
    int min_freq = INT32_MAX;
    bool ejected = false;
    u_int64_t v_to_eject;
    if(this->num_used < this->size){
        // return -1; // no ejection
        return this->num_used;
    }
    ejected = this->frequency_counters->PopFront(v_to_eject);
    if(!ejected)    return -1;

    int removed_index = -1;
    auto temp = this->byte_size;
#if defined USE_HASHMAP
    if(this->use_cacheline_small){
        this->byte_size -= this->cache_hash_s[v_to_eject].byte_size;
        if(this->cache_hash_s[v_to_eject].byte_size == 0) this->zero_count--;
        this->cache_hash_s.erase(v_to_eject);
        // assert(this->cache_hash_s.count(v_to_eject) == 0);

    } else {
        this->byte_size -= this->cache_hash[v_to_eject].byte_size;
        if(this->cache_hash[v_to_eject].byte_size == 0) this->zero_count--;
        this->cache_hash.erase(v_to_eject);
        // assert(this->cache_hash.count(v_to_eject) == 0);

    }
#elif defined USE_LIST
    if(this->use_cacheline_small){
        this->byte_size -= this->target_vertices_s[this->index_map[v_to_eject]].byte_size;
    } else {
        this->byte_size -= this->target_vertices[this->index_map[v_to_eject]].byte_size;
    }
    removed_index = this->index_map[v_to_eject];
    this->index_map.erase(v_to_eject);

#endif
    // removed_index = this->index_map[v_to_eject];
    // this->index_map.erase(v_to_eject);

    if(this->byte_size < 0){
        std::cout << "Something wrong with underflow: " <<  temp << " - " << this->cache_hash[v_to_eject].byte_size << " = " << this->byte_size << std::endl;
        if(this->cache_hash.count(v_to_eject))  std::cout << "There was valid cache line\n";
        else    std::cout << "There was no valid cache line as suspected!\n";
    }
    // assert(this->cache_hash.count(v_to_eject) != 0);
    assert(this->byte_size >= 0);
    this->num_used--;
    // return v_to_eject;
    return removed_index;

    // for(auto &kv: this->read_count_hash){
    //     if(kv.second < min_freq){
    //         v_to_eject = kv.first;
    //     }
    // }

    // EXTREMELY INEFFICIENT (or something else in this method, like .erase()?)
    for(auto &[vertex, a_cache_line]: this->cache_hash){
        // if(a_cache_line.read_count < min_freq){
        if(a_cache_line.read_count_a < min_freq){
            v_to_eject = vertex;
        }
    }
    this->byte_size -= this->cache_hash[v_to_eject].byte_size;
    this->cache_hash.erase(v_to_eject);
    // this->read_count_hash.erase(v_to_eject);
    return -1; // Already ejected
}

int CustomCache::LFU_LRU(int cluster_index)
{  
    u_int64_t v_to_eject;
    if(this->cluster_size_used[cluster_index] < this->size){
        return this->cluster_size_used[cluster_index];
    }
    bool ejected = this->cluster_freq_counter[cluster_index].PopFront(v_to_eject);
    if (!ejected)   return -1;

    if(this->use_cacheline_small){
        this->byte_size -= this->cluster_s_cache[cluster_index][v_to_eject].byte_size;
        this->cluster_s_cache[cluster_index].erase(v_to_eject);
    } else {
        this->byte_size -= this->cluster_cache[cluster_index][v_to_eject].byte_size;
        this->cluster_cache[cluster_index].erase(v_to_eject);
    }
    this->cluster_size_used[cluster_index]--;
    this->num_used--;
    return -1; // return value unused
}

int CustomCache::RandomEject()
{
    if(this->num_used < this->size){
        return -1;
    }

    // int index_to_eject = bounded_rand_mask(this->size);
    int index_to_eject = rand() % this->size;
    assert(index_to_eject < this->size);
    auto list_it = this->vertices_list.begin();
    advance(list_it, index_to_eject);
    u_int64_t v_to_eject = *list_it;
    this->vertices_list.erase(list_it);

    assert(this->byte_size >= 0);
    if(this->use_cacheline_small){
        this->byte_size -= this->cache_hash_s[v_to_eject].byte_size;
        this->cache_hash_s.erase(v_to_eject);
    } else {
        this->byte_size -= this->cache_hash[v_to_eject].byte_size;
        this->cache_hash.erase(v_to_eject);
    }
    assert(this->byte_size >= 0);
    this->num_used--;

    return v_to_eject;
}

int CustomCache::FIFO(bool use_zero_vertices)
{
    u_int64_t v_to_eject;
    if(!use_zero_vertices){
        if(this->num_used < this->size){
            return -1;
        }

        v_to_eject = this->vertices_list.back();
        this->vertices_list.pop_back();

        if(this->use_cacheline_small){
            this->byte_size -= this->cache_hash_s[v_to_eject].byte_size;
            this->cache_hash_s.erase(v_to_eject);
        } else {
            this->byte_size -= this->cache_hash[v_to_eject].byte_size;
            this->cache_hash.erase(v_to_eject);
        }
        assert(this->byte_size >= 0);
        this->num_used--;
    } else {
        if(this->zeroes_used < this->size_zeros){
            return -1;
        }
        v_to_eject = this->zero_vertices_list.back();
        this->zero_vertices_list.pop_back();
        this->zero_vertices_set.erase(v_to_eject);
        assert(this->cache_hash.count(v_to_eject) == 0);
        assert(this->cache_hash_s.count(v_to_eject) == 0);
        this->zeroes_used--;
    }

    return v_to_eject;
}

// Used on clustered cache for only empty (zero) cachelines
int CustomCache::FIFO(int cluster_index)
{
    u_int64_t v_to_eject;
    if(this->cluster_zero_size_used[cluster_index] < this->size_zeros){
        return -1;
    }
    v_to_eject = this->cluster_zero_vertices_list[cluster_index].back();
    this->cluster_zero_vertices_list[cluster_index].pop_back();
    this->cluster_zero_vertices_set[cluster_index].erase(v_to_eject);
    this->cluster_zero_size_used[cluster_index]--;
    // this->zeroes_used--;
    this->zero_count--;
    this->byte_size -= 1;

    return v_to_eject;
}

void CustomCache::ClearAll()
{
    for(int i = 0; i < this->size; ++i){
        this->cacheline_in_use[i] = false;
        this->read_count[i] = 0;
    }
}

void CustomCache::Resize(int new_size)
{
    // Interesting to change max size to study affect of size
    this->size = new_size;
    this->cacheline_in_use = std::vector<bool>(new_size);
    this->read_count = std::vector<int>(new_size);
    this->source_vertex = std::vector<u_int64_t>(new_size);
    this->target_vertices = std::vector<CacheLine>(new_size);
}

int CustomCache::GetSize(bool debug)
{
    // todo:
    // return total size in byte OR in num elements stored
    return this->byte_size * 8;
}

void CustomCache::PrintCounterStats()
{
    std::cout << this->size << " Printing frequency counts of cache with size: " << this->byte_size << std::endl;
    this->frequency_counters->PrintCounterStats();
}
