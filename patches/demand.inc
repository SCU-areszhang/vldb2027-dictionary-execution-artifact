// P09. This file is inserted inside namespace duckdb in execute_function.cpp.
// No change to ExecuteFunctionState's binary layout. ExpressionExecutor creates our subclass.
namespace {
enum class Mode09 { NATIVE, DEMAND, FULL, FULL_FLAT };
static Mode09 ReadMode09() {
    const char *v = std::getenv("P09_MODE");
    if (!v || std::strcmp(v, "native") == 0) return Mode09::NATIVE;
    if (std::strcmp(v, "demand") == 0) return Mode09::DEMAND;
    if (std::strcmp(v, "full") == 0) return Mode09::FULL;
    if (std::strcmp(v, "full_flat") == 0) return Mode09::FULL_FLAT;
    throw InternalException("Unknown P09_MODE");
}
static const Mode09 mode09 = ReadMode09();
struct Memo09 {
    string dictionary;
    std::vector<uint8_t> marks; // 0 unseen, 1 known non-null, 2 known NULL, 3 in this batch
    std::vector<int64_t> values;
    // Store the positions of distinct unseen IDs in order of first occurrence.
    SelectionVector missing;
    Memo09(const string &id, idx_t n):dictionary(id),marks(n,0),values(n),missing(STANDARD_VECTOR_SIZE) {}
};
struct State09 final : public ExecuteFunctionState {
    using ExecuteFunctionState::ExecuteFunctionState;
    unique_ptr<Memo09> memo;
    void ResetDictionaryStates() override {
        memo.reset();
        ExecuteFunctionState::ResetDictionaryStates();
    }
};
static bool Supported09(const BoundFunctionExpression &expr,const Vector &input,const Vector &output) {
    if (output.GetType().id()!=LogicalTypeId::BIGINT || input.GetType().id()!=LogicalTypeId::VARCHAR) return false;
    const auto &fn = expr.Function().GetName();
    return fn=="instr" || fn=="strpos" || fn=="length" || fn=="strlen" || fn=="levenshtein";
}
#ifdef P09_TRACE
static void Log09(const BoundFunctionExpression &expr, const char *mode, idx_t slots, idx_t n, bool init,
                   idx_t evaluations, idx_t prior, idx_t duplicates, idx_t payload, idx_t tags, idx_t scratch) {
    const char *path=std::getenv("P09_TRACE_PATH");
    if(!path) return;
    static std::mutex mu;
    std::lock_guard<std::mutex> guard(mu);
    static std::ofstream out(path);
    out << expr.Function().GetName().GetIdentifierName() << "," << mode << "," << slots << "," << n << "," << init
        << "," << evaluations << "," << prior << "," << duplicates << "," << payload << "," << tags << "," << scratch << "\n";
}
#endif
static bool Demand09(const BoundFunctionExpression &expr,DataChunk &args,ExpressionState &state,Vector &result,
                     idx_t column,const string &id,idx_t slots) {
    auto *executor=dynamic_cast<State09 *>(&state);
    if(!executor || args.size()==0 || args.size()>STANDARD_VECTOR_SIZE || !slots) return false;
    auto &holder=executor->memo;
    auto &input=args.data[column];
    const auto count=args.size();
    const auto &sel=DictionaryVector::SelVector(input);
    const bool initialize=!holder || holder->dictionary!=id || holder->marks.size()!=slots;
    if(initialize) {
        holder.reset();
        holder=make_uniq<Memo09>(id,slots);
    }
    auto &cache=*holder;
    auto flags=cache.marks.data();
    auto values=cache.values.data();
    idx_t misses=0;
#ifdef P09_TRACE
    idx_t prior=0, duplicates=0;
#endif
    for(idx_t i=0;i<count;i++) {
        const idx_t key=sel.get_index(i);
        if(key>=slots) throw InternalException("P09 invalid dictionary position");
        if(!flags[key]) {
            flags[key]=3;
            cache.missing.set_index(misses++,key);
        }
#ifdef P09_TRACE
        else if(flags[key]==3) ++duplicates;
        else ++prior;
#endif
    }
    if(misses) {
        try {
            DataChunk compact;
            compact.InitializeEmpty(args.GetTypes());
            for(idx_t c=0;c<args.ColumnCount();c++) {
                if(c==column) {
                    compact.data[c].Slice(DictionaryVector::Child(input),cache.missing,misses);
                } else {
                    if(args.data[c].GetVectorType()!=VectorType::CONSTANT_VECTOR)
                        throw InternalException("P09 requires foldable constants");
                    compact.data[c].Reference(args.data[c]);
                }
            }
            compact.SetChildCardinality(misses);
            Vector tmp(result.GetType());
            expr.Function().Execute(compact,state,tmp);
            FlatVector::SetSize(tmp,misses);
            UnifiedVectorFormat fmt;
            tmp.ToUnifiedFormat(fmt);
            auto vals=fmt.GetData<int64_t>();
            for(idx_t j=0;j<misses;j++) {
                const idx_t key=cache.missing.get_index(j);
                const idx_t source=fmt.sel->get_index(j);
                if(fmt.validity.RowIsValid(source)) {values[key]=vals[source];flags[key]=1;}
                else flags[key]=2;
            }
            args.SetChildCardinality(count);
        } catch (...) {
            holder.reset();
            args.SetChildCardinality(count);
            throw;
        }
    }
    // Emit a flat BIGINT vector. Consumers cannot read an unpopulated dictionary position.
    FlatVector::PrepareForOverwrite(result,count);
    FlatVector::SetSize(result,count);
    auto dst=FlatVector::GetDataMutable<int64_t>(result);
    auto &mask=FlatVector::ValidityMutable(result);
    mask.SetAllValid(count);
    for(idx_t i=0;i<count;i++) {
        const idx_t key=sel.get_index(i);
        dst[i]=values[key];
        if(flags[key]==2) mask.SetInvalid(i);
    }
#ifdef P09_TRACE
    Log09(expr,"demand",slots,count,initialize,misses,prior,duplicates,cache.values.capacity()*sizeof(int64_t),
          cache.marks.capacity(),STANDARD_VECTOR_SIZE*sizeof(sel_t));
#endif
    return true;
}
} // namespace

