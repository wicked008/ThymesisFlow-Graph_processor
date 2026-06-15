#include "graph_helper_arrow.h"

arrow::Result<shared_ptr<arrow::Table>> CreateArrowInMemoryGraph(
    vector<unordered_map<u_int64_t, vector<int64_t>>>& graph, arrow::MemoryPool* pool)
{
    shared_ptr<arrow::Field> bank_source, bank_target, time_trans, amount;
    shared_ptr<arrow::Schema> schema;

    bank_source = arrow::field("source account ID", arrow::uint64());
    bank_target = arrow::field("target account ID", arrow::list(arrow::uint64()));
    amount = arrow::field("amount", arrow::list(arrow::float64()));
    time_trans = arrow::field("time", arrow::list(arrow::int64()));
    schema = arrow::schema({bank_source, bank_target, time_trans, amount});
    
    arrow::UInt64Builder source_builder;
    arrow::ListBuilder target_list_builder(pool, make_shared<arrow::UInt64Builder>(pool));
    arrow::UInt64Builder* target_builder = 
        static_cast<arrow::UInt64Builder*>(target_list_builder.value_builder());

    arrow::ListBuilder amount_list_builder(pool, make_shared<arrow::DoubleBuilder>(pool));
    arrow::DoubleBuilder* amount_builder =
        static_cast<arrow::DoubleBuilder*>(amount_list_builder.value_builder());

    arrow::ListBuilder time_list_builder(pool, make_shared<arrow::Int64Builder>(pool));
    arrow::Int64Builder* time_builder = 
        static_cast<arrow::Int64Builder*>(time_list_builder.value_builder());


    for(int i = 0; i < graph.size(); i++){
        ARROW_RETURN_NOT_OK(source_builder.Append(i));

        ARROW_RETURN_NOT_OK(target_list_builder.Append());
        ARROW_RETURN_NOT_OK(amount_list_builder.Append());
        ARROW_RETURN_NOT_OK(time_list_builder.Append());
        
    
        vector<u_int64_t> targets_vec;
        vector<double> amounts_vec;
        vector<int64_t> times_vec;

        for(auto targets_kv: graph[i]){
            for(auto time_value: targets_kv.second){
                targets_vec.push_back(targets_kv.first);
                amounts_vec.push_back((double)rand());
                times_vec.push_back(time_value);
            }
        }
        ARROW_RETURN_NOT_OK(target_builder->AppendValues(
            targets_vec.data(), targets_vec.size()
        ));
        ARROW_RETURN_NOT_OK(amount_builder->AppendValues(
            amounts_vec.data(), amounts_vec.size()
        ));
        ARROW_RETURN_NOT_OK(time_builder->AppendValues(
            times_vec.data(), times_vec.size()
        ));

        assert(targets_vec.size() == amounts_vec.size());
        assert(amounts_vec.size() == times_vec.size());
    }

    shared_ptr<arrow::Array> src, tgt, amnt, tm;
    ARROW_ASSIGN_OR_RAISE(src, source_builder.Finish());
    ARROW_RETURN_NOT_OK(target_list_builder.Finish(&tgt));
    ARROW_RETURN_NOT_OK(amount_list_builder.Finish(&amnt));
    ARROW_RETURN_NOT_OK(time_list_builder.Finish(&tm));

    shared_ptr<arrow::Table> table;
    table = arrow::Table::Make(schema, {src, tgt, tm, amnt});

    cout << "Successfully transformed naive in-memory graph into Arrow Table\n";
    cout << table->ToString() << endl;

    return table;
}

// V1 table is less compact
arrow::Result<shared_ptr<arrow::Table>> CreateArrowInMemoryGraphV1(
    vector<unordered_map<u_int64_t, vector<int64_t>>>& graph, arrow::MemoryPool* pool, bool reverse_graph
    , bool debug_print)
{
    shared_ptr<arrow::Field> bank_source, bank_target, time_trans, amount;
    shared_ptr<arrow::Schema> schema;

    // "Easy" way of creating reverse graph without new function
    if(reverse_graph){
        // bank_source = arrow::field("target account ID", arrow::uint64());
        bank_target = arrow::field("source account ID", arrow::list(arrow::uint64()));
        // amount = arrow::field("amount", arrow::list(arrow::list(arrow::float64())));
        time_trans = arrow::field("time", arrow::list(arrow::int64()));
        // schema = arrow::schema({bank_source, bank_target, time_trans, amount});
        schema = arrow::schema({bank_target, time_trans});
    } else {
        // bank_source = arrow::field("source account ID", arrow::uint64());
        bank_target = arrow::field("target account ID", arrow::list(arrow::uint64()));
        // amount = arrow::field("amount", arrow::list(arrow::list(arrow::float64())));
        time_trans = arrow::field("time", arrow::list(arrow::int64()));
        // schema = arrow::schema({bank_source, bank_target, time_trans, amount});
        schema = arrow::schema({bank_target, time_trans});
    }
    
    // // 1st column
    // arrow::UInt64Builder source_builder;

    // 2nd column
    arrow::ListBuilder target_list_builder(pool, make_shared<arrow::UInt64Builder>(pool));
    arrow::UInt64Builder* target_builder = 
        static_cast<arrow::UInt64Builder*>(target_list_builder.value_builder());
    
        // // 3rd column
    // shared_ptr<arrow::DoubleBuilder> amount_inner_builder = make_shared<arrow::DoubleBuilder>(pool);
    // shared_ptr<arrow::ListBuilder> amount_list2_builder= make_shared<arrow::ListBuilder>(pool, amount_inner_builder);
    // arrow::ListBuilder amount_list_builder(pool, amount_list2_builder);
    //     // static_cast<arrow::ListBuilder*>(amount_list_builder.value_builder());
    // arrow::DoubleBuilder* amount_builder =
    //     static_cast<arrow::DoubleBuilder*>(amount_list2_builder->value_builder());

    // arrow::ListBuilder amount_list_builder(pool, 
    //     make_shared<arrow::ListBuilder>(pool, make_shared<arrow::DoubleBuilder>(pool)));
    // arrow::ListBuilder* amount_list2_builder = 
    //     static_cast<arrow::ListBuilder*>(amount_list_builder.value_builder());
    // arrow::DoubleBuilder* amount_builder = 
    //     static_cast<arrow::DoubleBuilder*>(amount_list2_builder->value_builder());

    // First creates the hiearchy of builders
    // then pointers to builders are "extracted"
    // 4th column
    arrow::ListBuilder time_list_builder(pool, make_shared<arrow::Int64Builder>(pool));
    arrow::Int64Builder* time_builder = 
        static_cast<arrow::Int64Builder*>(time_list_builder.value_builder());

    for(int i = 0; i < graph.size(); i++){

        // Append to outer lists
        ARROW_RETURN_NOT_OK(target_list_builder.Append());
        // ARROW_RETURN_NOT_OK(amount_list_builder.Append());
        ARROW_RETURN_NOT_OK(time_list_builder.Append());
        
    
        vector<u_int64_t> targets_vec;
        // vector<double> amounts_vec;
        vector<int64_t> times_vec;
        vector<pair<int64_t, uint64_t>> entries;
        // cout << "Adding row " << i << endl;

        for(auto targets_kv: graph[i]){
            // cout << "\tTransaction target " << targets_kv.first << endl;
            // targets_vec.push_back(targets_kv.first);

            // Append to inner lists
            // ARROW_RETURN_NOT_OK(amount_list2_builder->Append());
            // Fill the inner nested lists
            for(auto time_value: targets_kv.second){
                // amounts_vec.push_back((double)rand());
                // times_vec.push_back(time_value);
                entries.push_back(make_pair(targets_kv.first, time_value));
                // ARROW_RETURN_NOT_OK(amount_builder->Append((double)rand()));
                // ARROW_RETURN_NOT_OK(time_builder->Append(time_value));
            }
            // cout << "\tAdded all of times and amounts in inner list\n";
            // ARROW_RETURN_NOT_OK(amount_builder->AppendValues(
            //     amounts_vec.data(), amounts_vec.size()
            // ));
            // ARROW_RETURN_NOT_OK(time_builder->AppendValues(
            //     times_vec.data(), times_vec.size()
            // ));
            // assert(amounts_vec.size() == times_vec.size());
            // amounts_vec.clear();
            // times_vec.clear();
        }

        auto sort_function = [](pair<int64_t, uint64_t> a, pair<int64_t, uint64_t> b)
        {
            return a.second < b.second;
        };
        sort(entries.begin(), entries.end(), sort_function);
        for (auto p: entries){
            ARROW_RETURN_NOT_OK(target_builder->Append(p.first));
            ARROW_RETURN_NOT_OK(time_builder->Append(p.second));
        }
        // ARROW_RETURN_NOT_OK(target_builder->AppendValues(
        //     targets_vec.data(), targets_vec.size()
        // ));
        // cout << "\tAppended all set out going transactions from " << i << endl;
    }

    // cout << "Added all transactions in table before finalization\n";

    shared_ptr<arrow::Array> src, tgt, amnt, tm;
    // ARROW_ASSIGN_OR_RAISE(src, source_builder.Finish());
    ARROW_RETURN_NOT_OK(target_list_builder.Finish(&tgt));
    // ARROW_RETURN_NOT_OK(amount_list_builder.Finish(&amnt));
    ARROW_RETURN_NOT_OK(time_list_builder.Finish(&tm));
    // cout << "Finalized columns before adding to table\n";
    shared_ptr<arrow::Table> table;
    // table = arrow::Table::Make(schema, {src, tgt, tm, amnt});
    table = arrow::Table::Make(schema, {tgt, tm});

    if (reverse_graph){
        cout << "Successfully transformed naive REVERSE in-memory graph into Arrow Table V1\n";
    } else {
        cout << "Successfully transformed naive in-memory graph into Arrow Table V1\n";
    }
    if (debug_print)    cout << table->ToString() << endl;

    return table;
}

// Creates V2 table that is more compact
arrow::Result<shared_ptr<arrow::Table>> CreateArrowInMemoryGraphV2(
    vector<unordered_map<u_int64_t, vector<int64_t>>>& graph, arrow::MemoryPool* pool, bool reverse_graph
    , bool debug_print)
{
    shared_ptr<arrow::Field> bank_source, bank_target, time_trans, amount;
    shared_ptr<arrow::Schema> schema;

    // "Easy" way of creating reverse graph without new function
    if(reverse_graph){
        // bank_source = arrow::field("target account ID", arrow::uint64());
        bank_target = arrow::field("source account ID", arrow::list(arrow::uint64()));
        // amount = arrow::field("amount", arrow::list(arrow::list(arrow::float64())));
        time_trans = arrow::field("time", arrow::list(arrow::list(arrow::int64())));
        // schema = arrow::schema({bank_source, bank_target, time_trans, amount});
        schema = arrow::schema({bank_target, time_trans});
    } else {
        // bank_source = arrow::field("source account ID", arrow::uint64());
        bank_target = arrow::field("target account ID", arrow::list(arrow::uint64()));
        // amount = arrow::field("amount", arrow::list(arrow::list(arrow::float64())));
        time_trans = arrow::field("time", arrow::list(arrow::list(arrow::int64())));
        // schema = arrow::schema({bank_source, bank_target, time_trans, amount});
        schema = arrow::schema({bank_target, time_trans});
    }
    
    // // 1st column
    // arrow::UInt64Builder source_builder;
    // 2nd column
    arrow::ListBuilder target_list_builder(pool, make_shared<arrow::UInt64Builder>(pool));
    arrow::UInt64Builder* target_builder = 
        static_cast<arrow::UInt64Builder*>(target_list_builder.value_builder());
    // // 3rd column
    // shared_ptr<arrow::DoubleBuilder> amount_inner_builder = make_shared<arrow::DoubleBuilder>(pool);
    // shared_ptr<arrow::ListBuilder> amount_list2_builder= make_shared<arrow::ListBuilder>(pool, amount_inner_builder);
    // arrow::ListBuilder amount_list_builder(pool, amount_list2_builder);
    //     // static_cast<arrow::ListBuilder*>(amount_list_builder.value_builder());
    // arrow::DoubleBuilder* amount_builder =
    //     static_cast<arrow::DoubleBuilder*>(amount_list2_builder->value_builder());

    // arrow::ListBuilder amount_list_builder(pool, 
    //     make_shared<arrow::ListBuilder>(pool, make_shared<arrow::DoubleBuilder>(pool)));
    // arrow::ListBuilder* amount_list2_builder = 
    //     static_cast<arrow::ListBuilder*>(amount_list_builder.value_builder());
    // arrow::DoubleBuilder* amount_builder = 
    //     static_cast<arrow::DoubleBuilder*>(amount_list2_builder->value_builder());

    // First creates the hiearchy of builders
    // then pointers to builders are "extracted"
    // 4th column
    arrow::ListBuilder time_list_builder(pool, 
        make_shared<arrow::ListBuilder>(pool, make_shared<arrow::Int64Builder>(pool)));
    arrow::ListBuilder* time_list2_builder = 
        static_cast<arrow::ListBuilder*>(time_list_builder.value_builder());
    arrow::Int64Builder* time_builder = 
        static_cast<arrow::Int64Builder*>(time_list2_builder->value_builder());

    // GPT Version is better
    // First creates inner builders and passes those to the outer builder
    // auto time_inner_builder = std::make_shared<arrow::Int32Builder>(pool);
    // auto time_list2_builder = std::make_shared<arrow::ListBuilder>(pool, time_inner_builder);
    // arrow::ListBuilder time_list_builder(pool, time_list2_builder);
    // auto* time_builder = time_inner_builder.get();

    // cout << "Right before graph iteration\n";
    for(int i = 0; i < graph.size(); i++){
        // ARROW_RETURN_NOT_OK(source_builder.Append(i));

        // Append to outer lists
        ARROW_RETURN_NOT_OK(target_list_builder.Append());
        // ARROW_RETURN_NOT_OK(amount_list_builder.Append());
        ARROW_RETURN_NOT_OK(time_list_builder.Append());
        
    
        vector<u_int64_t> targets_vec;
        vector<double> amounts_vec;
        vector<int64_t> times_vec;
        // cout << "Adding row " << i << endl;

        for(auto targets_kv: graph[i]){
            // cout << "\tTransaction target " << targets_kv.first << endl;
            ARROW_RETURN_NOT_OK(target_builder->Append(targets_kv.first));
            // targets_vec.push_back(targets_kv.first);

            // Append to inner lists
            // ARROW_RETURN_NOT_OK(amount_list2_builder->Append());
            ARROW_RETURN_NOT_OK(time_list2_builder->Append());
            // Fill the inner nested lists
            for(auto time_value: targets_kv.second){
                // amounts_vec.push_back((double)rand());
                // times_vec.push_back(time_value);
                // ARROW_RETURN_NOT_OK(amount_builder->Append((double)rand()));
                ARROW_RETURN_NOT_OK(time_builder->Append(time_value));
            }
            // cout << "\tAdded all of times and amounts in inner list\n";
            // ARROW_RETURN_NOT_OK(amount_builder->AppendValues(
            //     amounts_vec.data(), amounts_vec.size()
            // ));
            // ARROW_RETURN_NOT_OK(time_builder->AppendValues(
            //     times_vec.data(), times_vec.size()
            // ));
            // assert(amounts_vec.size() == times_vec.size());
            // amounts_vec.clear();
            // times_vec.clear();
        }
        // ARROW_RETURN_NOT_OK(target_builder->AppendValues(
        //     targets_vec.data(), targets_vec.size()
        // ));
        // cout << "\tAppended all set out going transactions from " << i << endl;
    }

    // cout << "Added all transactions in table before finalization\n";

    shared_ptr<arrow::Array> src, tgt, amnt, tm;
    // ARROW_ASSIGN_OR_RAISE(src, source_builder.Finish());
    ARROW_RETURN_NOT_OK(target_list_builder.Finish(&tgt));
    // ARROW_RETURN_NOT_OK(amount_list_builder.Finish(&amnt));
    ARROW_RETURN_NOT_OK(time_list_builder.Finish(&tm));
    // cout << "Finalized columns before adding to table\n";
    shared_ptr<arrow::Table> table;
    // table = arrow::Table::Make(schema, {src, tgt, tm, amnt});
    table = arrow::Table::Make(schema, {tgt, tm});

    if (reverse_graph){
        cout << "Successfully transformed naive REVERSE in-memory graph into Arrow Table V2\n";
    } else {
        cout << "Successfully transformed naive in-memory graph into Arrow Table V2\n";
    }
    if (debug_print)    cout << table->ToString() << endl;

    return table;
}


arrow::Result<shared_ptr<arrow::Table>> CreateReverseArrowInMemoryGraph(
    vector<unordered_map<u_int64_t, vector<int64_t>>>& r_graph, arrow::MemoryPool* pool)
{
    shared_ptr<arrow::Field> bank_source, bank_target, time_trans, amount;
    shared_ptr<arrow::Schema> schema;

    bank_target = arrow::field("target account ID", arrow::list(arrow::uint64()));
    bank_source = arrow::field("source account ID", arrow::uint64());
    amount = arrow::field("amount", arrow::list(arrow::float64()));
    time_trans = arrow::field("time", arrow::list(arrow::int64()));
    schema = arrow::schema({bank_target, bank_source, time_trans, amount});
    
    arrow::UInt64Builder target_builder;
    arrow::ListBuilder source_list_builder(pool, make_shared<arrow::UInt64Builder>(pool));
    arrow::UInt64Builder* source_builder = 
        static_cast<arrow::UInt64Builder*>(source_list_builder.value_builder());

    arrow::ListBuilder amount_list_builder(pool, make_shared<arrow::DoubleBuilder>(pool));
    arrow::DoubleBuilder* amount_builder =
        static_cast<arrow::DoubleBuilder*>(amount_list_builder.value_builder());

    arrow::ListBuilder time_list_builder(pool, make_shared<arrow::Int64Builder>(pool));
    arrow::Int64Builder* time_builder = 
        static_cast<arrow::Int64Builder*>(time_list_builder.value_builder());


    for(int i = 0; i < r_graph.size(); i++){
        ARROW_RETURN_NOT_OK(target_builder.Append(i));

        ARROW_RETURN_NOT_OK(source_list_builder.Append());
        ARROW_RETURN_NOT_OK(amount_list_builder.Append());
        ARROW_RETURN_NOT_OK(time_list_builder.Append());
        
    
        vector<u_int64_t> sources_vec;
        vector<double> amounts_vec;
        vector<int64_t> times_vec;

        for(auto sources_kv: r_graph[i]){
            for(auto time_value: sources_kv.second){
                sources_vec.push_back(sources_kv.first);
                amounts_vec.push_back((double)rand());
                times_vec.push_back(time_value);
            }
        }
        ARROW_RETURN_NOT_OK(source_builder->AppendValues(
            sources_vec.data(), sources_vec.size()
        ));
        ARROW_RETURN_NOT_OK(amount_builder->AppendValues(
            amounts_vec.data(), amounts_vec.size()
        ));
        ARROW_RETURN_NOT_OK(time_builder->AppendValues(
            times_vec.data(), times_vec.size()
        ));

        assert(sources_vec.size() == amounts_vec.size());
        assert(amounts_vec.size() == times_vec.size());
    }

    shared_ptr<arrow::Array> src, tgt, amnt, tm;
    ARROW_ASSIGN_OR_RAISE(tgt, target_builder.Finish());
    ARROW_RETURN_NOT_OK(source_list_builder.Finish(&src));
    ARROW_RETURN_NOT_OK(amount_list_builder.Finish(&amnt));
    ARROW_RETURN_NOT_OK(time_list_builder.Finish(&tm));

    shared_ptr<arrow::Table> table;
    table = arrow::Table::Make(schema, {tgt, src, tm, amnt});

    cout << "Successfully transformed naive REVERSE in-memory graph into Arrow Table\n";
    cout << table->ToString() << endl;

    return table;
}


void DetectScatterGather(const shared_ptr<arrow::Table>& table_graph, edge& test_edge, vector<SCPattern>& patterns)
{

    auto target_list = static_pointer_cast<arrow::ListArray>(table_graph->column(1)->chunk(0));
    auto target_list_raw = std::static_pointer_cast<arrow::UInt64Array>(target_list->values());
    const u_int64_t* t_base = target_list_raw->raw_values();
    
    u_int64_t u = test_edge.from;
    uint64_t v = test_edge.to;

    // Phase one detection
    const u_int64_t *u_next, *v_next;
    std::set<u_int64_t> w_prev;
    u_int64_t u_next_size, v_next_size, w_prev_size;

    u_next = t_base + target_list->value_offset(u);
    u_next_size =  target_list->value_offset(u+1) - target_list->value_offset(u);

    v_next = t_base + target_list->value_offset(v);
    v_next_size = target_list->value_offset(v+1) - target_list->value_offset(v);

    set<u_int64_t> u_next_set, v_next_set;
    // #pragma omp parallel
    for(int i = 0; i < v_next_size; i++){
        w_prev.clear();
        u_int64_t w = v_next[i];
        if (v_next_set.count(w) > 0){
            continue;
        } else {
            v_next_set.insert(w);
        }
        v_next_set.insert(w);
        for(size_t i = 0; i < table_graph->num_rows(); i++){
            const u_int64_t* begin = t_base + target_list->value_offset(i);
            const u_int64_t* end = t_base + target_list->value_offset(i+1);
            std::vector<u_int64_t> new_temp(begin, end);
            for(auto j=0; j < (end - begin); j++){
                if (new_temp[j] == w ) 
                w_prev.insert(i);
            }
        }
        int count = 0;
        set<u_int64_t> tmp_intersection;
        for(auto a: w_prev){
            for(int i = 0; i < u_next_size; i++){
                u_next_set.insert(u_next[i]);
                if (a == u_next[i]) 
                    tmp_intersection.insert(a);
                    count++; // This count counts duplicates in table
            }
        }
        if (tmp_intersection.size() >= 2){
            #pragma omp critical
            {
                patterns.push_back({u, static_cast<int>(tmp_intersection.size()), w});
            }
        } 
    }

    // // For debugging purposes
    // cout << "ARROW: \n";
    // cout << "U Next: \n";
    // printSet(u_next_set);
    // cout << "V Next: \n";
    // printSet(v_next_set);
    
    //phase 2
    std::set<u_int64_t> u_prev, v_prev;
    for (int i = 0; i < table_graph->num_rows(); i++){
        const u_int64_t* begin = t_base + target_list->value_offset(i);
        const u_int64_t* end =  t_base + target_list->value_offset(i+1);
        std::vector<u_int64_t> new_temp(begin, end);
        for (auto j=0; j < end-begin; j++) {
            if (new_temp[j] == u){
                u_prev.insert(i);
                // std::cout << i << " added to u_prev\n";
            } 
            if (new_temp[j] == v) {
                v_prev.insert(i);
                // std::cout << i << " added to v_prev\n";
            }
        }
    }

    // // For debugging purposes
    // cout << "U Prev: \n";
    // printSet(u_prev);
    // cout << "V Prev: \n";
    // printSet(v_prev);
    
    // #pragma omp parallel
    for (u_int64_t w: u_prev){
        const u_int64_t* begin = t_base + target_list->value_offset(w);
        const u_int64_t* end =  t_base + target_list->value_offset(w+1);
        std::vector<u_int64_t> w_next(begin, end);
        // std::set<u_int64_t> temp(begin, begin + (end-begin));
        // cout << "W Next: \n";
        // printSet(temp);
        std::set<u_int64_t> intersection;
        int count = 0;
        for(int j = 0 ; j < end-begin; j++){
            for(u_int64_t a: v_prev){
                if (w_next[j] == a) {
                    intersection.insert(a);
                    count++;
                }  

            }
            
        }
        // cout << "intersection: " << endl;
        if (intersection.size() >= 2){
            #pragma omp critical
            {
                patterns.push_back({w, static_cast<int>(intersection.size()), v});
            }
        } 
    }

}

// V1 is recreated to test the less compact table 
// WORKS ONLY WITH TIME SORTED DATA!!! Why? It needs to scan ALL entries and will be VERY slow!
void DetectScatterGather_V1(const shared_ptr<arrow::Table>& table_graph
    , const shared_ptr<arrow::Table>& r_table_graph
    , edge& test_edge, vector<SCPattern>& patterns
    , long window_size
    , int32_t* scatter_gather_bins
    , uint64_t* remote_target, int64_t* remote_time
    , uint64_t* r_remote_source, int64_t* r_remote_time
    // , const shared_ptr<RemoteGraph>& remote_graph = nullptrs
    // , const shared_ptr<RemoteGraph>& r_remote_graph = nullptr
)
{
#ifndef DEBUG_SCATTER_GATHER
    assert(scatter_gather_bins != nullptr);
#endif
    // cout << "Gets into funciton\n";
    long min_tw = window_size > 0 ? test_edge.time - window_size : 0;

    auto target_list = static_pointer_cast<arrow::ListArray>(table_graph->column(0)->chunk(0));
    const u_int64_t* t_base;
    // auto target_list_raw = std::static_pointer_cast<arrow::UInt64Array>(target_list->values());
    // t_base = target_list_raw->raw_values();
    
    // New in V2
    auto source_list = static_pointer_cast<arrow::ListArray>(r_table_graph->column(0)->chunk(0));
    const u_int64_t* s_base;
    // auto source_list_raw = std::static_pointer_cast<arrow::UInt64Array>(source_list->values());
    // s_base = source_list_raw->raw_values();

    // New for shifting time windows
    auto target_time_list = static_pointer_cast<arrow::ListArray>(table_graph->column(1)->chunk(0));
    const int64_t* target_time_list_base;
    // cout << target_time_list->values() << endl;
    
    auto src_time_list = static_pointer_cast<arrow::ListArray>(r_table_graph->column(1)->chunk(0));
    const int64_t* src_time_list_base;
    // cout << src_time_list->values() << endl;

    if (remote_target == nullptr  || r_remote_source == nullptr) {
        // cout << "Remote graph not valid, using normal\n";
        auto target_list_raw = std::static_pointer_cast<arrow::UInt64Array>(target_list->values());
        t_base = target_list_raw->raw_values();

        auto source_list_raw = std::static_pointer_cast<arrow::UInt64Array>(source_list->values());
        s_base = source_list_raw->raw_values();

        target_time_list_base = static_pointer_cast<arrow::Int64Array>(target_time_list->values())->raw_values();
        
        src_time_list_base = static_pointer_cast<arrow::Int64Array>(src_time_list->values())->raw_values();
    } else {
        // cout << "Both remote graphs are valid\n";
        // t_base = remote_graph->target;
        // s_base = r_remote_graph->source;

        // target_time_list_base = remote_graph->time;
        // src_time_list_base = r_remote_graph->time;
        t_base = remote_target;
        s_base = r_remote_source;
        target_time_list_base = remote_time;
        src_time_list_base = r_remote_time;
    }

    u_int64_t u = test_edge.from;
    u_int64_t v = test_edge.to;
    int64_t tran_time = test_edge.time;

    // Phase one detection
    const u_int64_t *u_next, *v_next, *w_prev;
    u_int64_t u_next_size, v_next_size, w_prev_size;
    // std::set<u_int64_t> v_next_set, w_prev_set;
    std::unordered_set<u_int64_t> u_next_set, v_next_set, w_prev_set;

    u_next = t_base + target_list->value_offset(u);
    u_next_size =  target_list->value_offset(u+1) - target_list->value_offset(u);

    v_next = t_base + target_list->value_offset(v);
    v_next_size = target_list->value_offset(v+1) - target_list->value_offset(v);
    
    const int64_t* u_next_t_raw = target_time_list_base + target_time_list->value_offset(u);

#ifdef MERGE_DEFAULT
    for (auto i = 0; i < u_next_size; i++) {
        auto t_value = u_next_t_raw[i];
#ifndef USING_SORTED_DATA   // Not sorted data are not supported
        if (window_size > 0) {
            if (min_tw <= t_value && t_value <= tran_time) {
                u_next_set.insert(u_next[index]);
            }
        } else if (t_value <= tran_time) {
                u_next_set.insert(u_next[index]);
            break;
        }
#else
        if (t_value > tran_time){
            break;
        } else if (min_tw <= t_value){
            u_next_set.insert(u_next[i]);
        }
#endif
    }

    auto v_next_t_raw = target_time_list_base + target_time_list->value_offset(v);
    for (auto i = 0; i < v_next_size; i++) {
        auto t_value = v_next_t_raw[i];
#ifndef USING_SORTED_DATA
        if (window_size > 0) {
            if (min_tw <= t_value && t_value <= tran_time) {
                v_next_set.insert(v_next[i]);
            }
        } else if (t_value <= tran_time) {
            v_next_set.insert(v_next[i]);
        }
#else
        if (t_value > tran_time){
            break;
        } else if (min_tw <= t_value) {
            v_next_set.insert(v_next[i]);
        }
#endif
    }
    // // For debugging purposes
    // cout << "ARROW V2: \n";
    // cout << "U Next: \n";
    // printSet(u_next_set);
    // cout << "V Next: \n";
    // printSet(v_next_set);

    // Cannot use omp with sets
    // #pragma omp parallel for private(w_prev, w_prev_size, w_prev_set)
    for(auto w: v_next_set){
        w_prev_set.clear();

        auto w_prev = s_base + source_list->value_offset(w);
        w_prev_size = source_list->value_offset(w+1) - source_list->value_offset(w);

        auto w_prev_t_raw = src_time_list_base + src_time_list->value_offset(w);

        // For each w-
        for(auto j = 0; j < w_prev_size; j++){
            auto t_value = w_prev_t_raw[j];
            // cout << i << "-" << j << "\t" << w << "\t" << t_value << endl;
#ifndef USING_SORTED_DATA
            if (window_size > 0) {
                if (min_tw <= t_value && t_value <= tran_time) {
                    w_prev_set.insert(w_prev[j]);
                }
            } else if (t_value <= tran_time) {
                w_prev_set.insert(w_prev[j]);                    
            }
#else
            if (t_value > tran_time) {
                break;
            } else if (min_tw <= t_value) {
                w_prev_set.insert(w_prev[j]);                    
            }
#endif
        }

        // cout << "w_prev of vertex " << w << ": ";
        // printSet(w_prev_set);

        auto intersection_size = 0;
        for(auto a: u_next_set){
            if(w_prev_set.count(a)){
                intersection_size++;
            }
        }
        if (intersection_size >= 2) {
            #pragma omp critical
            {
#ifdef DEBUG_SCATTER_GATHER
                patterns.push_back({u, intersection_size, w});
                // std::cout<< "v1 transaction: "<< u << "->" << v << " with pattern: " << u << "->"<< w <<endl;
#else
                scatter_gather_bins[std::min(intersection_size, 30)]++;
#endif
            }
        }
    }
    // cout << "Passes phase 1\n";
    
    //phase 2
    const u_int64_t *u_prev, *v_prev, *w_next;
    u_int64_t u_prev_size, v_prev_size, w_next_size;
    std::unordered_set<u_int64_t> u_prev_set, v_prev_set, w_next_set;
    
    u_prev = s_base + source_list->value_offset(u);
    u_prev_size = source_list->value_offset(u+1) - source_list->value_offset(u);
    auto u_prev_t_raw = src_time_list_base + src_time_list->value_offset(u);
    assert(source_list->value_offset(u) == src_time_list->value_offset(u));
    for (auto i = 0; i < u_prev_size; i++) {
        auto t_value = u_prev_t_raw[i];
#ifndef USING_SORTED_DATA
        if (window_size > 0) {
            if (min_tw <= t_value && t_value <= tran_time) {
                u_prev_set.insert(u_prev[i]);
                break;
            }
        } else if (t_value <= tran_time) {
            u_prev_set.insert(u_prev[i]);
            break;
        }
#else
        if (t_value > tran_time) {
            break;
        } else if (min_tw <= t_value) {
            u_prev_set.insert(u_prev[i]);
        }
#endif
    }
    
    v_prev = s_base + source_list->value_offset(v);
    v_prev_size = source_list->value_offset(v+1) - source_list->value_offset(v);
    auto v_prev_t_raw = src_time_list_base + src_time_list->value_offset(v);
    for (auto i = 0; i < v_prev_size; i++) {
            auto t_value = v_prev_t_raw[i];
#ifndef USING_SORTED_DATA
        if (window_size > 0) {
            if (min_tw <= t_value && t_value <= tran_time) {
                v_prev_set.insert(v_prev[i]);
                break;
            }
        } else if (t_value <= tran_time) {
            v_prev_set.insert(v_prev[i]);
            break;
        }
#else
        if (t_value > tran_time) {
            break;
        } else if (min_tw <= t_value) {
            v_prev_set.insert(v_prev[i]);
        }
#endif
    }
    // cout << "Passes u- and v- mask creation\n";
    // // For debugging purposes
    // cout << "U Prev: \n";
    // printSet(u_prev_set);
    // cout << "V Prev: \n";
    // printSet(v_prev_set);

    // #pragma omp parallel for shared(target_time_list, v_prev) 
    for (auto w: u_prev_set){
        w_next_set.clear();

        auto w_next = t_base + target_list->value_offset(w);
        auto w_next_size = target_list->value_offset(w+1) - target_list->value_offset(w);
        auto w_next_t_raw = target_time_list_base + target_time_list->value_offset(w);

        for(auto i = 0; i < w_next_size; i++){
            auto t_value = w_next_t_raw[i];
#ifndef USING_SORTED_DATA // NOT FUNCTIONAL!!!
            if (window_size > 0) {
                if (min_tw <= t_value && t_value <= tran_time) {
                    w_next_set.insert(w_next[i]);
                }
            } else if (t_value <= tran_time) {
                w_next_set.insert(w_next[i]);
            }
#else
            if (t_value > tran_time) {
                break;
            } else if (min_tw <= t_value) {
                w_next_set.insert(w_next[i]);
            }
#endif
        }

        // cout << "w_next of vertex " << w << ": ";
        // printSet(w_next_set);

        // std::set<u_int64_t> intersection;
        int intersection_count = 0;
        for(auto a: v_prev_set){
            if(w_next_set.count(a)){
                intersection_count++;
            }
        }
        if (intersection_count >= 2){
            #pragma omp critical
            {
#ifdef DEBUG_SCATTER_GATHER
                patterns.push_back({w, intersection_count, v});
                // std::cout<< "v1 transaction: "<< u << "->" << v << " with pattern: " << w << "->"<< v <<endl;
                // cout << "U Prev: \n";
                // printSet(u_prev_set);
                // cout << "V Prev: \n";
                // printSet(v_prev_set);cout << "w_next of vertex " << w << ": ";
                // printSet(w_next_set);
#else
                scatter_gather_bins[std::min(intersection_count, 30)]++;
#endif
            }
        } 
        // cout << "intersection: " << endl;
        // printSet(intersection);
    }
    // cout << "Passes phase 2\n";
#endif

}

// V2 is the latest version with compact table
// V2 uses 2 graphs, both outgoing and incoming edges
// The commented lines are for arrow API implementations that were too slow
void DetectScatterGather_V2(const shared_ptr<arrow::Table>& table_graph
    , const shared_ptr<arrow::Table>& r_table_graph
    , edge& test_edge, vector<SCPattern>& patterns
    , long window_size
    , int32_t* scatter_gather_bins
    , bool debug
    , uint64_t* remote_target, int64_t* remote_time
    , uint64_t* r_remote_source, int64_t* r_remote_time
    // , const shared_ptr<RemoteGraph>& remote_graph
    // , const shared_ptr<RemoteGraph>& r_remote_graph
)
{
#ifndef DEBUG_SCATTER_GATHER
    assert(scatter_gather_bins != nullptr);
#endif
    if (test_edge.from == test_edge.to)     return; // Skipping circular transaction
    // cout << "Gets into funciton\n";
    long min_tw = window_size > 0 ? test_edge.time - window_size : 0;

    auto target_list = static_pointer_cast<arrow::ListArray>(table_graph->column(0)->chunk(0));
    const u_int64_t* t_base;
    // auto target_list_raw = std::static_pointer_cast<arrow::UInt64Array>(target_list->values());
    // t_base = target_list_raw->raw_values();
    
    // New in V2
    auto source_list = static_pointer_cast<arrow::ListArray>(r_table_graph->column(0)->chunk(0));
    const u_int64_t* s_base;
    // auto source_list_raw = std::static_pointer_cast<arrow::UInt64Array>(source_list->values());
    // s_base = source_list_raw->raw_values();

    // New for shifting time windows
    auto target_time_list = static_pointer_cast<arrow::ListArray>(table_graph->column(1)->chunk(0));
    auto target_time_list_inner = static_pointer_cast<arrow::ListArray>(target_time_list->values());

    const int64_t* target_time_list_base;
    // cout << target_time_list->values() << endl;
    
    auto src_time_list = static_pointer_cast<arrow::ListArray>(r_table_graph->column(1)->chunk(0));
    auto src_time_list_inner = static_pointer_cast<arrow::ListArray>(src_time_list->values());
    const int64_t* src_time_list_base;
    // cout << src_time_list->values() << endl;

    if (remote_target == nullptr  || r_remote_source == nullptr) {
        // cout << "Remote graph not valid, using normal\n";
        auto target_list_raw = std::static_pointer_cast<arrow::UInt64Array>(target_list->values());
        t_base = target_list_raw->raw_values();

        auto source_list_raw = std::static_pointer_cast<arrow::UInt64Array>(source_list->values());
        s_base = source_list_raw->raw_values();

        target_time_list_base = static_pointer_cast<arrow::Int64Array>(target_time_list_inner->values())->raw_values();
        
        src_time_list_base = static_pointer_cast<arrow::Int64Array>(src_time_list_inner->values())->raw_values();
    } else {
        // cout << "Both remote graphs are valid\n";
        // t_base = remote_graph->target;
        // s_base = r_remote_graph->source;

        // target_time_list_base = remote_graph->time;
        // src_time_list_base = r_remote_graph->time;
        t_base = remote_target;
        s_base = r_remote_source;
        target_time_list_base = remote_time;
        src_time_list_base = r_remote_time;
    }

    u_int64_t u = test_edge.from;
    u_int64_t v = test_edge.to;
    int64_t tran_time = test_edge.time;

    // Phase one detection
    const u_int64_t *u_next, *v_next, *w_prev;
    u_int64_t u_next_size, v_next_size, w_prev_size;
    // std::set<u_int64_t> v_next_set, w_prev_set;
    // std::unordered_set<u_int64_t> u_next_set;
    std::vector<u_int64_t> v_next_vec{};


    u_next = t_base + target_list->value_offset(u);
    u_next_size =  target_list->value_offset(u+1) - target_list->value_offset(u);

    v_next = t_base + target_list->value_offset(v);
    v_next_size = target_list->value_offset(v+1) - target_list->value_offset(v);
    
    const int64_t* u_next_t_raw;
    auto u_next_time_list_offset = target_time_list->value_offset(u);

#ifdef MERGE_DEFAULT
    // TODO: use arrow api instead of a mask for filtering
    // It might require ACERO as multiple compute kernels are required
    bool u_next_mask[u_next_size];
    // U+ boolean mask creation
    for (auto i = 0; i < u_next_size; i++) {
        auto index = i + u_next_time_list_offset;
        auto t_list_size = target_time_list_inner->value_offset(index+1) - target_time_list_inner->value_offset(index);
        auto inner_list = target_time_list_base + target_time_list_inner->value_offset(index);
        for (auto j = 0; j < t_list_size; j++) {
            u_next_mask[i] = false;
            auto t_value = inner_list[j];
            // cout << u_next[i] << "\t inner time: " << t_value << endl; 
#ifndef USING_SORTED_DATA
            if (window_size > 0) {
                if (min_tw <= t_value && t_value <= tran_time) {
                    u_next_mask[i] = true;
                    break;
                }
            } else if (t_value <= tran_time) {
                u_next_mask[i] = true;
                break;
            }
#else
            if (t_value > tran_time){
                break;
            } else if (min_tw <= t_value){
                u_next_mask[i] = true;
                break;
            }
#endif
        }
    }

    bool v_next_mask[v_next_size];
    // V+ boolean mask creation
    auto v_next_t_offset = target_time_list->value_offset(v);
    for (auto i = 0; i < v_next_size; i++) {
        auto index = i + v_next_t_offset;
        auto t_list_size = target_time_list_inner->value_offset(index+1) - target_time_list_inner->value_offset(index);
        auto inner_list = target_time_list_base + target_time_list_inner->value_offset(index);
        for (auto j = 0; j < t_list_size; j++) {
            v_next_mask[i] = false;
            // auto t_value = inner_list->Value(j);
            auto t_value = inner_list[j];
#ifndef USING_SORTED_DATA
            if (window_size > 0) {
                if (min_tw <= t_value && t_value <= tran_time) {
                    v_next_mask[i] = true;
                    break;
                }
            } else if (t_value <= tran_time) {
                v_next_mask[i] = true;
                break;
            }
#else
            if (t_value > tran_time){
                break;
            } else if (min_tw <= t_value) {
                v_next_mask[i] = true;
                break;
            }
#endif
        }
    }
    // cout << "Passes u+ and v+ mask creation\n";

    // Note: These are not used in latest version
    // set<u_int64_t> u_next_set(u_next, u_next+u_next_size);
    // set<u_int64_t> v_next_set(v_next, v_next+v_next_size);
    // unordered_set<u_int64_t> u_next_set(u_next, u_next + u_next_size);
    #pragma omp parallel for private(w_prev, w_prev_size) //, w_prev_set)
    for(int i = 0; i < v_next_size; i++){
        // w_prev_set.clear();
        if (!v_next_mask[i])    continue; 
        
        // if(debug)   v_next_set.insert(v_next[i]);

        u_int64_t w = v_next[i];
        if (w == u)     continue; // This skips scatter-gather from & to same account

        w_prev = s_base + source_list->value_offset(w);
        w_prev_size = source_list->value_offset(w+1) - source_list->value_offset(w);
        bool w_prev_mask[w_prev_size];
        // assert(w_prev_size == src_time_list->value_length(w));

        auto src_times_offset = src_time_list->value_offset(w);

        // For each w-
        for(auto j = 0; j < w_prev_size; j++){
            auto index = src_times_offset + j;
            auto t_list_size = src_time_list_inner->value_offset(index + 1) - src_time_list_inner->value_offset(index);
            auto inner_time_list_raw = src_time_list_base + src_time_list_inner->value_offset(index);
            for(auto k = 0; k < t_list_size; k++){
                w_prev_mask[j] = false;
                auto t_value = inner_time_list_raw[k];
                // cout << i << "-" << j << "\t" << w << "\t" << t_value << endl;
#ifndef USING_SORTED_DATA
                if (window_size > 0) {
                    if (min_tw <= t_value && t_value <= tran_time) {
                        w_prev_mask[j] = true;
                        // w_prev_set.insert(w_prev[j]);
                        break;
                    }
                } else if (t_value <= tran_time) {
                    w_prev_mask[j] = true;
                    // w_prev_set.insert(w_prev[j]);                    
                    break;
                }
#else
                if (t_value > tran_time) {
                    break;
                } else if (min_tw <= t_value) {
                    w_prev_mask[j] = true;
                    // w_prev_set.insert(w_prev[j]);                    
                    break;
                }
#endif
            }
        }

        

        set<u_int64_t> tmp_intersection;
        for(int j = 0; j < u_next_size; j++){
            if (!u_next_mask[j])    continue;
            // if(debug)   u_next_set.insert(u_next[j]);
            for(int k = 0; k < w_prev_size; k++){
                if (!w_prev_mask[k])    continue;
                // if(debug)   w_prev_set.insert(w_prev[k]);
                // u_next_set.insert(u_next[i]);
                if (w_prev[k] == u_next[j]) {
                    // if(u_next[j] != u && u_next[j] != w){   // filters circular transactions
                        tmp_intersection.insert(u_next[j]);
                    // }    
                }
            }
        }

        // // For debugging purposes
        // if(debug){
        //     cout << "ARROW V2: \n";
        //     cout << "U Next: \n";
        //     printSet(u_next_set);
        //     cout << "V Next: \n";
        //     printSet(v_next_set);
        //     cout << "w_prev of vertex " << w << ": ";
        //     printSet(w_prev_set);
        // }

        if (tmp_intersection.size() >= 2) {
            #pragma omp critical
            {
#ifdef DEBUG_SCATTER_GATHER
                // std::cout<< "transaction: "<< u << "->" << v << " with pattern: " << u << "->"<< w <<endl;
                patterns.push_back({u, tmp_intersection.size(), w});
#else
                // if(debug)    patterns.push_back({u, static_cast<int>(tmp_intersection.size()), w});
                scatter_gather_bins[std::min((int)tmp_intersection.size(), 30)]++;
#endif
            }
        }
    }
    // cout << "Passes phase 1\n";
    
    //phase 2
    const u_int64_t *u_prev, *v_prev;
    u_int64_t u_prev_size, v_prev_size;
    

    u_prev = s_base + source_list->value_offset(u);
    u_prev_size = source_list->value_offset(u+1) - source_list->value_offset(u);
    // std::set<u_int64_t> u_prev_set;
    std::vector<u_int64_t> u_prev_vec{};

    v_prev = s_base + source_list->value_offset(v);
    v_prev_size = source_list->value_offset(v+1) - source_list->value_offset(v);
    // std::unordered_set<u_int64_t> v_prev_set;

    bool u_prev_mask[u_prev_size];
    auto u_prev_time_offset = src_time_list->value_offset(u);
    // U- boolean mask creation
    for (auto i = 0; i < u_prev_size; i++) {
        auto index = u_prev_time_offset + i;
        auto t_list_size = src_time_list_inner->value_offset(index + 1) - src_time_list_inner->value_offset(index);
        auto inner_list = src_time_list_base + src_time_list_inner->value_offset(index);
        for (auto j = 0; j < t_list_size; j++) {
            auto t_value = inner_list[j];
            u_prev_mask[i] = false;
#ifndef USING_SORTED_DATA
            if (window_size > 0) {
                if (min_tw <= t_value && t_value <= tran_time) {
                    u_prev_mask[i] = true;
                    // u_prev_set.insert(u_prev[i]);
                    break;
                }
            } else if (t_value <= tran_time) {
                u_prev_mask[i] = true;
                // u_prev_set.insert(u_prev[i]);
                break;
            }
#else
            if (t_value > tran_time) {
                break;
            } else if (min_tw <= t_value) {
                u_prev_mask[i] = true;
                // if(debug)   u_prev_set.insert(u_prev[i]);
                break;
            }
#endif
        }
    }

    bool v_prev_mask[v_prev_size];
    auto v_prev_time_offset = src_time_list->value_offset(v);
    // V- boolean mask creation
    for (auto i = 0; i < v_prev_size; i++) {
        auto index = v_prev_time_offset + i;
        auto t_list_size = src_time_list_inner->value_offset(index + 1) - src_time_list_inner->value_offset(index);
        auto inner_list = src_time_list_base + src_time_list_inner->value_offset(index);

        for (auto j = 0; j < t_list_size; j++) {
            auto t_value = inner_list[j];
            v_prev_mask[i] = false;
#ifndef USING_SORTED_DATA
            if (window_size > 0) {
                if (min_tw <= t_value && t_value <= tran_time) {
                    v_prev_mask[i] = true;
                    // v_prev_set.insert(v_prev[i]);
                    break;
                }
            } else if (t_value <= tran_time) {
                v_prev_mask[i] = true;
                // v_prev_set.insert(v_prev[i]);
                break;
            }
#else
            if (t_value > tran_time) {
                break;
            } else if (min_tw <= t_value) {
                v_prev_mask[i] = true;
                // if(debug) v_prev_set.insert(v_prev[i]);
                break;
            }
#endif
        }
    }
    // cout << "Passes u- and v- mask creation\n";
    // For debugging purposes
    // if(debug){
    //     cout << "U Prev: \n";
    //     printSet(u_prev_set);
    //     cout << "V Prev: \n";
    //     printSet(v_prev_set);
    // }

    #pragma omp parallel for shared(target_time_list, v_prev) 
    for (int i = 0; i < u_prev_size; i++){
        if (!u_prev_mask[i]) continue;
        
        u_int64_t w = u_prev[i];
        if (w == v)     continue; // This skips scatter-gather from & to same account
        const u_int64_t* begin = t_base + target_list->value_offset(w);
        const u_int64_t* end =  t_base + target_list->value_offset(w+1);
        auto w_next = begin;
        auto w_next_size = end - begin;
        // std::vector<u_int64_t> w_next(begin, end);
        // std::set<u_int64_t> w_next_set;
        
        bool w_next_mask[w_next_size];
        auto w_next_time_offset = target_time_list->value_offset(w);

        int intersection_count = 0;
        for(auto j = 0; j < w_next_size; j++){
            // auto inner_time_list = static_pointer_cast<arrow::Int64Array>(w_time_list->value_slice(j));
            // auto inner_time_list = w_t_list_raw + w_time_list->value_offset(j);

            auto index = w_next_time_offset + j;
            auto t_list_size = target_time_list_inner->value_offset(index + 1) - target_time_list_inner->value_offset(index);
            auto inner_time_list = target_time_list_base + target_time_list_inner->value_offset(index);

            for(auto k = 0; k < t_list_size; k++){
                w_next_mask[j] = false;
                auto t_value = inner_time_list[k];
#ifndef USING_SORTED_DATA
                if (window_size > 0) {
                    if (min_tw <= t_value && t_value <= tran_time) {
                        w_next_mask[j] = true;
                        // w_next_set.insert(w_next[j]);
                        break;
                    }
                } else if (t_value <= tran_time) {
                    w_next_mask[j] = true;
                    // w_next_set.insert(w_next[j]);
                    break;
                }
#else
                if (t_value > tran_time) {
                    break;
                } else if (min_tw <= t_value) {
                    w_next_mask[j] = true;
                    // if(debug)   w_next_set.insert(w_next[j]);
                    break;
                }
#endif
            }
        }

        // if(debug){
        //     cout << "w_next of vertex " << w << ": ";
        //     printSet(w_next_set);
        // }

        std::set<u_int64_t> intersection;
        for(int j = 0 ; j < end-begin; j++){
            if (!w_next_mask[j]) continue;
            for (int k = 0; k < v_prev_size; k++) {
                if (!v_prev_mask[k]) continue;
                    // if (w_next[j] == a) {
                if (w_next[j] == v_prev[k]) {
                    // if(v_prev[k] != v && v_prev[k] != w){   // filters circular transactions
                        intersection.insert(w_next[j]);
                    // }
                }  
            }
        }
        if (intersection.size() >= 2){
            #pragma omp critical
            {
#ifdef DEBUG_SCATTER_GATHER
                patterns.push_back({w, intersection.size(), v});
                // std::cout<< "transaction: "<< u << "->" << v << " with pattern: " << w << "->"<< v <<endl;
                // cout << "U Prev: \n";
                // printSet(u_prev_set);
                // cout << "V Prev: \n";
                // printSet(v_prev_set);cout << "w_next of vertex " << w << ": ";
                // printSet(w_next_set);
#else
                // if(debug)   patterns.push_back({w, static_cast<int>(intersection.size()), v});
                scatter_gather_bins[std::min((int)intersection.size(), 30)]++;
#endif
            }
        } 
        // cout << "intersection: " << endl;
        // printSet(intersection);
    }
    // cout << "Passes phase 2\n";
#endif

#ifdef MERGE_LOOKUP
    // U+ boolean mask creation
    for (auto i = 0; i < u_next_size; i++) {
        auto index = i + u_next_time_list_offset;
        auto t_list_size = target_time_list_inner->value_offset(index+1) - target_time_list_inner->value_offset(index);
        auto inner_list = target_time_list_base + target_time_list_inner->value_offset(index);
        for (auto j = 0; j < t_list_size; j++) {
            auto t_value = inner_list[j];
            // cout << u_next[i] << "\t inner time: " << t_value << endl; 
            if (window_size > 0) {
                if (min_tw <= t_value && t_value <= tran_time) {
                    u_next_set.insert(u_next[i]);
                    break;
                }
            } else if (t_value <= tran_time) {
                u_next_set.insert(u_next[i]);
                break;
            }
        }
    }

    // V+ boolean mask creation
    auto v_next_t_offset = target_time_list->value_offset(v);
    for (auto i = 0; i < v_next_size; i++) {
        auto index = i + v_next_t_offset;
        auto t_list_size = target_time_list_inner->value_offset(index+1) - target_time_list_inner->value_offset(index);
        auto inner_list = target_time_list_base + target_time_list_inner->value_offset(index);
        for (auto j = 0; j < t_list_size; j++) {
            auto t_value = inner_list[j];
            if (window_size > 0) {
                if (min_tw <= t_value && t_value <= tran_time) {
                    // v_next_set.insert(v_next[i]);
                    v_next_vec.push_back(v_next[i]);
                    break;
                }
            } else if (t_value <= tran_time) {
                // v_next_set.insert(v_next[i]);
                v_next_vec.push_back(v_next[i]);
                break;
            }
        }
    }
    // cout << "Passes u+ and v+ mask creation\n";
    // // For debugging purposes
    // cout << "ARROW V2: \n";
    // cout << "U Next: \n";
    // printSet(u_next_set);
    // cout << "V Next: \n";
    // printSet(v_next_set);

    #pragma omp parallel for private(w_prev, w_prev_size, w_prev_set)
    // for(int i = 0; i < v_next_size; i++){
    for (auto w: v_next_vec){
        // w_prev_set.clear();
        
        w_prev = s_base + source_list->value_offset(w);
        w_prev_size = source_list->value_offset(w+1) - source_list->value_offset(w);        
        // assert(w_prev_size == src_time_list->value_length(w));

        auto src_times_offset = src_time_list->value_offset(w);
        int intersection_count = 0;
        // For each w-
        for(auto j = 0; j < w_prev_size; j++){
            auto index = src_times_offset + j;
            auto t_list_size = src_time_list_inner->value_offset(index + 1) - src_time_list_inner->value_offset(index);
            auto inner_time_list_raw = src_time_list_base + src_time_list_inner->value_offset(index);
            for(auto k = 0; k < t_list_size; k++){
                auto t_value = inner_time_list_raw[k];
                // cout << i << "-" << j << "\t" << w << "\t" << t_value << endl;
                if (window_size > 0) {
                    if (min_tw <= t_value && t_value <= tran_time) {
                    // V3 modification to algorithm
                        if(u_next_set.count(w_prev[j]) > 0) intersection_count++;
                        break;
                    }
                } else if (t_value <= tran_time) {
                    // V3 modification to algorithm
                    if(u_next_set.count(w_prev[j]) > 0) intersection_count++;
                    break;
                }
            }
        }
        if (intersection_count >= 2){
            #pragma omp critical
            {
#ifdef DEBUG_SCATTER_GATHER
                patterns.push_back({u, intersection_count, w});
#else
                scatter_gather_bins[std::min(intersection_count, 30)]++;
#endif
            }
        }
        // cout << "w_prev of vertex " << w << ": ";
        // printSet(w_prev_set);
    }
    // cout << "Passes phase 1\n";
    
    //phase 2
    const u_int64_t *u_prev, *v_prev;
    u_int64_t u_prev_size, v_prev_size;
    
    u_prev = s_base + source_list->value_offset(u);
    u_prev_size = source_list->value_offset(u+1) - source_list->value_offset(u);
    std::set<u_int64_t> u_prev_set;
    std::vector<u_int64_t> u_prev_vec{};

    v_prev = s_base + source_list->value_offset(v);
    v_prev_size = source_list->value_offset(v+1) - source_list->value_offset(v);
    std::unordered_set<u_int64_t> v_prev_set;

    auto u_prev_time_offset = src_time_list->value_offset(u);
    for (auto i = 0; i < u_prev_size; i++) {
        auto index = u_prev_time_offset + i;
        auto t_list_size = src_time_list_inner->value_offset(index + 1) - src_time_list_inner->value_offset(index);
        auto inner_list = src_time_list_base + src_time_list_inner->value_offset(index);
        for (auto j = 0; j < t_list_size; j++) {
            auto t_value = inner_list[j];
            // cout << t_value << "\tHERE a" << min_tw << "\t" << test_edge.time << endl;
            if (window_size > 0) {
                if (min_tw <= t_value && t_value <= tran_time) {
                    //V3
                    u_prev_vec.push_back(u_prev[i]);
                    break;
                }
            } else if (t_value <= tran_time) {
                //V3
                u_prev_vec.push_back(u_prev[i]);
                break;
            }
        }
    }

    auto v_prev_time_offset = src_time_list->value_offset(v);
    for (auto i = 0; i < v_prev_size; i++) {
        auto index = v_prev_time_offset + i;
        auto t_list_size = src_time_list_inner->value_offset(index + 1) - src_time_list_inner->value_offset(index);
        auto inner_list = src_time_list_base + src_time_list_inner->value_offset(index);      
        for (auto j = 0; j < t_list_size; j++) {
            auto t_value = inner_list[j];
            // cout << t_value << "\tHERE b" << min_tw << "\t" << test_edge.time << endl;
            if (window_size > 0) {
                if (min_tw <= t_value && t_value <= tran_time) {
                    v_prev_set.insert(v_prev[i]);
                    break;
                }
            } else if (t_value <= tran_time) {
                v_prev_set.insert(v_prev[i]);
                break;
            }
        }
    }
    // cout << "Passes u- and v- mask creation\n";
    // // For debugging purposes
    // cout << "U Prev: \n";
    // printSet(u_prev_set);
    // cout << "V Prev: \n";
    // printSet(v_prev_set);

    #pragma omp parallel for shared(target_time_list, v_prev) 
    for (u_int64_t w: u_prev_vec){
        const u_int64_t* begin = t_base + target_list->value_offset(w);
        const u_int64_t* end =  t_base + target_list->value_offset(w+1);
        auto w_next = begin;
        auto w_next_size = end - begin;
        

        auto w_next_time_offset = target_time_list->value_offset(w);
        int intersection_count = 0;
        for(auto j = 0; j < w_next_size; j++){
            auto index = w_next_time_offset + j;
            auto t_list_size = target_time_list_inner->value_offset(index + 1) - target_time_list_inner->value_offset(index);
            auto inner_time_list = target_time_list_base + target_time_list_inner->value_offset(index);
            for(auto k = 0; k < t_list_size; k++){
                auto t_value = inner_time_list[k];
                if (window_size > 0) {
                    if (min_tw <= t_value && t_value <= tran_time) {
                        // V3 modification to algorithm
                        if (v_prev_set.count(w_next[j]) > 0)    intersection_count++;
                        break;
                    }
                } else if (t_value <= tran_time) {
                    // V3 modification to algorithm
                    if (v_prev_set.count(w_next[j]) > 0)    intersection_count++;
                    break;
                }
            }
        }
        if (intersection_count >= 2){
            #pragma omp critical
            {
#ifdef DEBUG_SCATTER_GATHER
                patterns.push_back({w, intersection_count, v});
#else
                scatter_gather_bins[std::min(intersection_count, 30)]++;
#endif
            }
        }
    }
    // cout << "Passes phase 2\n";
#endif
}

// V1 uses the less compact table
int FindCycle_V1(const arrow::Table* graph
    , int cycle_length
    , vector<u_int64_t> &path
    // , unordered_map<u_int64_t, vector<u_int64_t>> &h
    // , vector<unordered_set<u_int64_t>> &h
    , vector<vector<u_int64_t>> &found_cycles
    , int depth
    , long trans_time
    , long window_size
    , int32_t* cycle_enumeration_bins 
    , u_int64_t* remote_target, int64_t* remote_time   
)
{
#ifndef DEBUG_CYCLE_ENUM
    assert(cycle_enumeration_bins != nullptr);
#endif
    if (path[0] == path[1])     return 0; // Skipping circular transaction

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

    shared_ptr<arrow::ListArray> targets_list = static_pointer_cast<arrow::ListArray>(graph->column(0)->chunk(0));
    auto targets = static_pointer_cast<arrow::UInt64Array>(targets_list->values());
    const u_int64_t* targets_raw_base;
    // targets_raw_base = targets->raw_values();


    // Started calling this "column" for more clarity
    shared_ptr<arrow::ListArray> times_column = static_pointer_cast<arrow::ListArray>(graph->column(1)->chunk(0));
    auto times_list = static_pointer_cast<arrow::Int64Array>(times_column->values());
    const int64_t* times_raw_base;

    if ((remote_target == nullptr) || (remote_time == nullptr)) {
        targets_raw_base = targets->raw_values();
        times_raw_base = times_list->raw_values();
    } else {
        targets_raw_base = remote_target;
        times_raw_base = remote_time;
    }

    const u_int64_t* start = targets_raw_base + targets_list->value_offset(head);
    const u_int64_t* end = targets_raw_base + targets_list->value_offset(head+1);
    u_int64_t len = end-start;

    // times_list_raw_base = static_pointer_cast<arrow::Int64Array>(times_list->values())->raw_values();
    auto times_list_raw = times_raw_base + times_column->value_offset(head);

    // EC2 path extension
    if (path.size() < cycle_length){
        std::unordered_set<uint64_t> next_heads;
        // Find unique targets within time window
        for (int i = 0; i < len; i++){
            auto t_value = times_list_raw[i];
#ifdef USING_SORTED_DATA 
            if (t_value > trans_time) {
                break;
            } else if (min_tw <= t_value) {
                next_heads.insert(start[i]);
            }
#else
            return -1; // ERROR, NON FUNCTIONAL!
#endif
        }
        // Then recurse for each available path without checking times again
        for (auto vertex: next_heads){
            if(!Contains(&path[0], path.size(), vertex)){
                // if(h.count(head) == 0){
                //     h[head] = vector<u_int64_t>();
                // }
                // if (!Contains(h[head], start[i])){
                // if (!h[head].count(vertex)){
                    path.push_back(vertex);
                    FindCycle_V1_recurse(graph, cycle_length, path, found_cycles, depth+1
                        , trans_time, window_size, cycle_enumeration_bins
                        , targets_raw_base, times_raw_base
                        );
                // }
            }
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
    const u_int64_t* tail_start = targets_raw_base + targets_list->value_offset(path.back());
    const u_int64_t* tail_end = targets_raw_base + targets_list->value_offset(path.back()+1);
    auto tail_times_list = times_raw_base + times_column->value_offset(path.back());

    unordered_set<uint64_t> tail_next;
    // Double checking something
    // assert(path.back() == head);
    for (int i = 0; i < tail_end-tail_start; i++){
        auto t_value = tail_times_list[i];
#ifdef USING_SORTED_DATA
                if (t_value > trans_time) {
                    break;
                } else if (min_tw <= t_value) {
                    tail_next.insert(tail_start[i]);
                }
#else
        return -1; // ERROR, NON FUNCTIONAL!
#endif       
    }
    for(auto vertex: tail_next){
        if (vertex == path[0]) {
            cycle_found = true;
            break;
        }
    }
    
    if (cycle_found) {
        #pragma omp critical 
        {
#ifdef DEBUG_CYCLE_ENUM
            found_cycles.push_back(vector<u_int64_t>(path));
#else
            assert(path.size() < 11);
            cycle_enumeration_bins[path.size()]++;
#endif
        }
        // Debugging cycle found
        // cout << "[k = " << k << "] Cycle found: [" << path[0] << "->" <<path[1] << "] L=" << path.size() << "\n";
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
    // // h[path[k-1]].push_back(path.back());
    // if (k != 1){
    //     h[path[k-1]].insert(path.back());
    // }
    // k--;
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


int FindCycle_V1_recurse(const arrow::Table* graph
    , int cycle_length
    , vector<u_int64_t> &path
    // , unordered_map<u_int64_t, vector<u_int64_t>> &h
    // , vector<unordered_set<u_int64_t>> &h
    , vector<vector<u_int64_t>> &found_cycles
    , int depth
    , long trans_time
    , long window_size
    , int32_t* cycle_enumeration_bins 
    , const u_int64_t* remote_target, const int64_t* remote_time   
)
{
#ifndef DEBUG_CYCLE_ENUM
    assert(cycle_enumeration_bins != nullptr);
#endif

    assert(remote_target != nullptr && remote_time != nullptr);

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

    shared_ptr<arrow::ListArray> targets_list = static_pointer_cast<arrow::ListArray>(graph->column(0)->chunk(0));
    auto targets = static_pointer_cast<arrow::UInt64Array>(targets_list->values());
    const u_int64_t* targets_raw_base;
    // targets_raw_base = targets->raw_values();


    // Started calling this "column" for more clarity
    shared_ptr<arrow::ListArray> times_column = static_pointer_cast<arrow::ListArray>(graph->column(1)->chunk(0));
    auto times_list = static_pointer_cast<arrow::Int64Array>(times_column->values());
    const int64_t* times_raw_base;

    targets_raw_base = remote_target;
    times_raw_base = remote_time;
    

    const u_int64_t* start = targets_raw_base + targets_list->value_offset(head);
    const u_int64_t* end = targets_raw_base + targets_list->value_offset(head+1);
    u_int64_t len = end-start;

    // times_list_raw_base = static_pointer_cast<arrow::Int64Array>(times_list->values())->raw_values();
    auto times_list_raw = times_raw_base + times_column->value_offset(head);

    // EC2 path extension
    if (path.size() < cycle_length){
        std::unordered_set<uint64_t> next_heads;
        // Find unique targets within time window
        for (int i = 0; i < len; i++){
            auto t_value = times_list_raw[i];
#ifdef USING_SORTED_DATA 
            if (t_value > trans_time) {
                break;
            } else if (min_tw <= t_value) {
                next_heads.insert(start[i]);
            }
#else
            return -1; // ERROR, NON FUNCTIONAL!
#endif
        }
        // Then recurse for each available path without checking times again
        for (auto vertex: next_heads){
            if(!Contains(&path[0], path.size(), vertex)){
                // if(h.count(head) == 0){
                //     h[head] = vector<u_int64_t>();
                // }
                // if (!Contains(h[head], start[i])){
                // if (!h[head].count(vertex)){
                    path.push_back(vertex);
                    FindCycle_V1_recurse(graph, cycle_length, path, found_cycles, depth+1
                        , trans_time, window_size, cycle_enumeration_bins
                        , targets_raw_base, times_raw_base
                        );
                // }
            }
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
    const u_int64_t* tail_start = targets_raw_base + targets_list->value_offset(path.back());
    const u_int64_t* tail_end = targets_raw_base + targets_list->value_offset(path.back()+1);
    auto tail_times_list = times_raw_base + times_column->value_offset(path.back());

    unordered_set<uint64_t> tail_next;
    // Double checking something
    // assert(path.back() == head);
    for (int i = 0; i < tail_end-tail_start; i++){
        auto t_value = tail_times_list[i];
#ifdef USING_SORTED_DATA
                if (t_value > trans_time) {
                    break;
                } else if (min_tw <= t_value) {
                    tail_next.insert(tail_start[i]);
                }
#else
        return -1; // ERROR, NON FUNCTIONAL!
#endif       
    }
    for(auto vertex: tail_next){
        if (vertex == path[0]) {
            cycle_found = true;
            break;
        }
    }
    
    if (cycle_found) {
        #pragma omp critical 
        {
#ifdef DEBUG_CYCLE_ENUM
            found_cycles.push_back(vector<u_int64_t>(path));
#else
            assert(path.size() < 11);
            cycle_enumeration_bins[path.size()]++;
#endif
        }
        // Debugging cycle found
        // cout << "[k = " << k << "] Cycle found: [" << path[0] << "->" <<path[1] << "] L=" << path.size() << "\n";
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
    // // h[path[k-1]].push_back(path.back());
    // if (k != 1){
    //     h[path[k-1]].insert(path.back());
    // }
    // k--;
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

// V2 uses compact table
// Returns number of found cycles
int FindCycle_V2(const arrow::Table* graph
    , int cycle_length
    , vector<u_int64_t> &path
    // , unordered_map<u_int64_t, vector<u_int64_t>> &h
    // , vector<unordered_set<u_int64_t>> &h
    , vector<vector<u_int64_t>> &found_cycles
    , int depth
    , long trans_time
    , long window_size
    , int32_t* cycle_enumeration_bins 
    , u_int64_t* remote_target, int64_t* remote_time   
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

    shared_ptr<arrow::ListArray> targets_list = static_pointer_cast<arrow::ListArray>(graph->column(0)->chunk(0));
    auto targets = static_pointer_cast<arrow::UInt64Array>(targets_list->values());
    const u_int64_t* targets_raw_base;
    // targets_raw_base = targets->raw_values();


    // Started calling this "column" for more clarity
    shared_ptr<arrow::ListArray> times_column = static_pointer_cast<arrow::ListArray>(graph->column(1)->chunk(0));
    // Single row of nested time list
    // auto times_list = static_pointer_cast<arrow::ListArray>(times_column->value_slice(head));
    auto times_list = static_pointer_cast<arrow::ListArray>(times_column->values());
    
    const int64_t* times_list_raw_base;

    if ((remote_target == nullptr) || (remote_time == nullptr)) {
        targets_raw_base = targets->raw_values();
        times_list_raw_base = static_pointer_cast<arrow::Int64Array>(times_list->values())->raw_values();
    } else {
        targets_raw_base = remote_target;
        times_list_raw_base = remote_time;
    }

    const u_int64_t* start = targets_raw_base + targets_list->value_offset(head);
    const u_int64_t* end = targets_raw_base + targets_list->value_offset(head+1);
    u_int64_t len = end-start;

    // times_list_raw_base = static_pointer_cast<arrow::Int64Array>(times_list->values())->raw_values();
    auto times_list_head_offset = times_column->value_offset(head);

    // EC2 path extension
    if (path.size() < cycle_length){
        
        for (int i = 0; i < len; i++){
            if(!Contains(&path[0], path.size(), start[i])){
                // if(h.count(head) == 0){
                //     h[head] = vector<u_int64_t>();
                // }
                // if (!Contains(h[head], start[i])){
                // if (!h[head].count(start[i])){
                    // auto inner_time_list = static_pointer_cast<arrow::Int64Array>(times_list->value_slice(i));
                    auto index = i + times_list_head_offset;
                    auto inner_time_list = times_list_raw_base + times_list->value_offset(index);
                    auto size_list = times_list->value_offset(index + 1) - times_list->value_offset(index);
                    for (auto j = 0; j < size_list; j++) {
                        // auto t_value = inner_time_list->Value(j);
                        auto t_value = inner_time_list[j];
#ifndef USING_SORTED_DATA
                        if (window_size > 0) {
                            if (min_tw <= t_value && t_value <= trans_time) {
                                path.push_back(start[i]);
                                // k++;
                                FindCycle_V2_recurse(graph, cycle_length, path, h, found_cycles, depth+1
                                    , trans_time, window_size, cycle_enumeration_bins
                                    , remote_target, remote_time
                                );
                                break;
                            }
                        } else if (t_value <= trans_time) {
                            path.push_back(start[i]);
                            // k++;
                            FindCycle_V2_recurse(graph,cycle_length, path, h, found_cycles, depth+1
                                , trans_time, window_size, cycle_enumeration_bins
                                , remote_target, remote_time
                                );
                            break;
                        }
#else
                        if (t_value > trans_time) {
                            break;
                        } else if (min_tw <= t_value) {
                            path.push_back(start[i]);
                            // k++;
                            // FindCycle_V2(graph,cycle_length, path, h, found_cycles, depth+1
                            //     , trans_time, window_size, cycle_enumeration_bins
                            //     , remote_target, remote_time
                            //     );
                            FindCycle_V2_recurse(graph,cycle_length, path, found_cycles, depth+1
                                , trans_time, window_size, cycle_enumeration_bins
                                , targets_raw_base, times_list_raw_base
                                );
                            break;
                        }
#endif
                    }

                    // path.push_back(start[i]);
                    // k++;
                    // // head = path[k];
                    // // cout << "Extended path with " << n.first << endl;
                    // FindCycle_V2(graph, cycle_length, path, h, found_cycles, depth+1);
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
    const u_int64_t* tail_start = targets_raw_base + targets_list->value_offset(path.back());
    const u_int64_t* tail_end = targets_raw_base + targets_list->value_offset(path.back()+1);
    auto tail_time_offset = times_column->value_offset(path.back());
    // Double checking something
    // assert(path.back() == head);
    for (int i = 0; i < tail_end-tail_start; i++){
        if (tail_start[i] == path[0]) {
            // auto time_list_outer = static_pointer_cast<arrow::ListArray>(times_column->value_slice(path.back()));
            // auto time_list_inner = static_pointer_cast<arrow::Int64Array>(time_list_outer->value_slice(i));
            auto index = i + tail_time_offset;
            auto tail_time_raw = times_list_raw_base + times_list->value_offset(index);
            auto size_list = times_list->value_offset(index+1) - times_list->value_offset(index);
            for (auto j = 0; j < size_list; j++) {
                // auto t_value = time_list_inner->Value(j);
                auto t_value = tail_time_raw[j];
#ifndef USING_SORTED_DATA
                if (window_size > 0) {
                    if (min_tw <= t_value && t_value <= trans_time) {
                        cycle_found = true;
                        break;
                    }
                }
                else if (t_value <= trans_time) {
                    cycle_found = true;
                    break;
                }
#else
                if (t_value > trans_time) {
                    break;
                } else if (min_tw <= t_value) {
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
            cycle_enumeration_bins[path.size()]++;
#endif
        }
        // Debugging cycle found
        // cout << "[k = " << k << "] Cycle found: [" << path[0] << "->" <<path[1] << "] L=" << path.size() << "\n";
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
    // // h[path[k-1]].push_back(path.back());
    // if (k != 1){
    //     h[path[k-1]].insert(path.back());
    // }
    // k--;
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


int FindCycle_V2_recurse(const arrow::Table* graph
    , int cycle_length
    , vector<u_int64_t> &path
    // , unordered_map<u_int64_t, vector<u_int64_t>> &h
    // , vector<unordered_set<u_int64_t>> &h
    , vector<vector<u_int64_t>> &found_cycles
    , int depth
    , long trans_time
    , long window_size
    , int32_t* cycle_enumeration_bins 
    , const u_int64_t* remote_target, const int64_t* remote_time   
)
{
#ifndef DEBUG_CYCLE_ENUM
    assert(cycle_enumeration_bins != nullptr);
#endif

    assert(remote_target != nullptr && remote_time != nullptr);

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

    shared_ptr<arrow::ListArray> targets_list = static_pointer_cast<arrow::ListArray>(graph->column(0)->chunk(0));
    auto targets = static_pointer_cast<arrow::UInt64Array>(targets_list->values());
    const u_int64_t* targets_raw_base;
    // targets_raw_base = targets->raw_values();


    // Started calling this "column" for more clarity
    shared_ptr<arrow::ListArray> times_column = static_pointer_cast<arrow::ListArray>(graph->column(1)->chunk(0));
    // Single row of nested time list
    // auto times_list = static_pointer_cast<arrow::ListArray>(times_column->value_slice(head));
    auto times_list = static_pointer_cast<arrow::ListArray>(times_column->values());
    
    const int64_t* times_list_raw_base;

    targets_raw_base = remote_target;
    times_list_raw_base = remote_time;

    const u_int64_t* start = targets_raw_base + targets_list->value_offset(head);
    const u_int64_t* end = targets_raw_base + targets_list->value_offset(head+1);
    u_int64_t len = end-start;

    // times_list_raw_base = static_pointer_cast<arrow::Int64Array>(times_list->values())->raw_values();
    auto times_list_head_offset = times_column->value_offset(head);

    // EC2 path extension
    if (path.size() < cycle_length){
        
        for (int i = 0; i < len; i++){
            if(!Contains(&path[0], path.size(), start[i])){
                // if(h.count(head) == 0){
                //     h[head] = vector<u_int64_t>();
                // }
                // if (!Contains(h[head], start[i])){
                // if (!h[head].count(start[i])){
                    // auto inner_time_list = static_pointer_cast<arrow::Int64Array>(times_list->value_slice(i));
                    auto index = i + times_list_head_offset;
                    auto inner_time_list = times_list_raw_base + times_list->value_offset(index);
                    auto size_list = times_list->value_offset(index + 1) - times_list->value_offset(index);
                    for (auto j = 0; j < size_list; j++) {
                        // auto t_value = inner_time_list->Value(j);
                        auto t_value = inner_time_list[j];
#ifndef USING_SORTED_DATA
                        if (window_size > 0) {
                            if (min_tw <= t_value && t_value <= trans_time) {
                                path.push_back(start[i]);
                                // k++;
                                FindCycle_V2(graph, cycle_length, path, h, found_cycles, depth+1
                                    , trans_time, window_size, cycle_enumeration_bins
                                    , remote_target, remote_time
                                );
                                break;
                            }
                        } else if (t_value <= trans_time) {
                            path.push_back(start[i]);
                            // k++;
                            FindCycle_V2(graph,cycle_length, path, h, found_cycles, depth+1
                                , trans_time, window_size, cycle_enumeration_bins
                                , remote_target, remote_time
                                );
                            break;
                        }
#else
                        if (t_value > trans_time) {
                            break;
                        } else if (min_tw <= t_value) {
                            path.push_back(start[i]);
                            // k++;
                            FindCycle_V2_recurse(graph,cycle_length, path, found_cycles, depth+1
                                , trans_time, window_size, cycle_enumeration_bins
                                , targets_raw_base, times_list_raw_base
                                );
                            break;
                        }
#endif
                    }

                    // path.push_back(start[i]);
                    // k++;
                    // // head = path[k];
                    // // cout << "Extended path with " << n.first << endl;
                    // FindCycle_V2(graph, cycle_length, path, h, found_cycles, depth+1);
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
    const u_int64_t* tail_start = targets_raw_base + targets_list->value_offset(path.back());
    const u_int64_t* tail_end = targets_raw_base + targets_list->value_offset(path.back()+1);
    auto tail_time_offset = times_column->value_offset(path.back());
    // Double checking something
    // assert(path.back() == head);
    for (int i = 0; i < tail_end-tail_start; i++){
        if (tail_start[i] == path[0]) {
            // auto time_list_outer = static_pointer_cast<arrow::ListArray>(times_column->value_slice(path.back()));
            // auto time_list_inner = static_pointer_cast<arrow::Int64Array>(time_list_outer->value_slice(i));
            auto index = i + tail_time_offset;
            auto tail_time_raw = times_list_raw_base + times_list->value_offset(index);
            auto size_list = times_list->value_offset(index+1) - times_list->value_offset(index);
            for (auto j = 0; j < size_list; j++) {
                // auto t_value = time_list_inner->Value(j);
                auto t_value = tail_time_raw[j];
#ifndef USING_SORTED_DATA
                if (window_size > 0) {
                    if (min_tw <= t_value && t_value <= trans_time) {
                        cycle_found = true;
                        break;
                    }
                }
                else if (t_value <= trans_time) {
                    cycle_found = true;
                    break;
                }
#else
                if (t_value > trans_time) {
                    break;
                } else if (min_tw <= t_value) {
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
            cycle_enumeration_bins[path.size()]++;
#endif
        }
        // Debugging cycle found
        // cout << "[k = " << k << "] Cycle found: [" << path[0] << "->" <<path[1] << "] L=" << path.size() << "\n";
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
    // // h[path[k-1]].push_back(path.back());
    // if (k != 1){
    //     h[path[k-1]].insert(path.back());
    // }
    // k--;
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