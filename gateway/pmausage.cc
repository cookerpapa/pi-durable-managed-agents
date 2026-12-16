#include <array>
#include <atomic>
#include <cctype>
#include <cstring>
#include <json-c/json.h>
#include <librdkafka/rdkafka.h>
#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <iterator>
#include <utility>

// CLIProxyAPI v8.1.25, native ABI 1 and plugin RPC schema 13.
namespace {
using namespace std;
struct Buffer {
    void *ptr;
    size_t len;
};
struct Plugin {
    uint32_t abi;
    int (*call)(const char *, const uint8_t *, size_t, Buffer *);
    void (*free_buffer)(void *, size_t);
    void (*shutdown)();
};
using Json = unique_ptr<json_object, decltype(&json_object_put)>;
using Clock = chrono::steady_clock;
static const char *registration =
    R"({"ok":true,"result":{"schema_version":13,"metadata":{"Name":"pmausage","Version":"0.1.0","Author":"cookerpapa","GitHubRepository":"https://github.com/cookerpapa/pi-durable-managed-agents","Logo":"https://github.com/cookerpapa.png","ConfigFields":[]},"capabilities":{"usage_plugin":true,"request_interceptor":true,"request_interceptor_omit_body_before":true,"request_interceptor_omit_body_after":true,"request_lifecycle_plugin":true}}})";
static const char *cleared = R"({"ok":true,"result":{"ClearHeaders":["X-Pma-Request"]}})";
static const char *ok = R"({"ok":true,"result":{}})";
static constexpr size_t maxRefs = 131072;
using Fields = array<string, 5>;
struct Meta {
    string trace;
    Fields account;
    Clock::time_point until;
    bool done = false, success = false;
};
// Completion and asynchronous usage may arrive in either order.
// Keep only identifiers for delayed reports. Both time and count bound the map.
static list<Meta> keep;
static unordered_map<string, list<Meta>::iterator> refs;
static mutex guard;
static atomic<unsigned long> sent{0}, lost{0}, evicted{0}, ignored{0}, bodies{0};
static rd_kafka_t *producer = nullptr;
static string topic;
static void warnDrop() {
    auto total = ++lost;
    if ((total & (total - 1)) == 0)
        fprintf(stderr, "pmausage delivery failures=%lu\n", total);
}
static void delivered(rd_kafka_t *, const rd_kafka_message_t *m, void *) {
    if (m->err)
        warnDrop();
    else
        ++sent;
}
static void connectKafka() {
    if (producer)
        return;
    const char *brokers = getenv("PMA_KAFKA_BROKERS"), *name = getenv("PMA_USAGE_TOPIC");
    if (!brokers || !*brokers || !name || !*name)
        return;
    topic = name;
    auto c = rd_kafka_conf_new();
    char err[256] = {};
    for (auto [k, v] :
         initializer_list<pair<const char *, const char *>>{{"bootstrap.servers", brokers},
                                                            {"enable.idempotence", "true"},
                                                            {"acks", "all"},
                                                            {"allow.auto.create.topics", "false"},
                                                            {"queue.buffering.max.kbytes", "8192"},
                                                            {"queue.buffering.max.messages", "12000"},
                                                            {"linger.ms", "5"},
                                                            {"delivery.timeout.ms", "15000"},
                                                            {"log_level", "0"}}) {
        if (rd_kafka_conf_set(c, k, v, err, sizeof(err)) != RD_KAFKA_CONF_OK) {
            rd_kafka_conf_destroy(c);
            warnDrop();
            return;
        }
    }
    rd_kafka_conf_set_dr_msg_cb(c, delivered);
    producer = rd_kafka_new(RD_KAFKA_PRODUCER, c, err, sizeof(err));
    if (!producer) {
        rd_kafka_conf_destroy(c);
        warnDrop();
    }
}
static json_object *get(json_object *j, const char *key) {
    return json_object_is_type(j, json_type_object) ? json_object_object_get(j, key) : nullptr;
}
static string str(json_object *j) {
    if (!json_object_is_type(j, json_type_string))
        return {};
    return string(json_object_get_string(j), json_object_get_string_len(j));
}
static bool uuid(const string &s) {
    if (s.size() != 36)
        return false;
    for (int i = 0; i < 36; ++i)
        if ((i == 8 || i == 13 || i == 18 || i == 23) ? s[i] != '-' : !isxdigit((unsigned char)s[i]))
            return false;
    return true;
}
static bool fields(json_object *j, Fields &out) {
    auto headers = get(get(j, "Headers"), "X-Pma-Request");
    if (!json_object_is_type(headers, json_type_array) || json_object_array_length(headers) != 1)
        return false;
    string v = str(json_object_array_get_idx(headers, 0));
    if (v.size() > 170 || v.size() < 149)
        return false;
    for (int i = 0; i < 4; i++) {
        out[i] = v.substr(i * 37, 36);
        if (!uuid(out[i]) || v[i * 37 + 36] != ' ')
            return false;
    }
    out[4] = v.substr(148);
    return out[4] == "generation" || out[4] == "compaction" || out[4] == "unknown";
}
static void field(json_object *j, const char *name, const string &v) {
    json_object_object_add(j, name, json_object_new_string_len(v.c_str(), (int)v.size()));
}
static bool modelName(const string &name) {
    return !name.empty() && name.size() <= 120 && all_of(name.begin(), name.end(), [](unsigned char c) {
        return isalnum(c) || c == '.' || c == '-' || c == '_' || c == '/' || c == ':' || c == '(' || c == ')';
    });
}
static void publish(const Fields &ids, const string &trace, json_object *j, bool usage) {
    if (!producer) {
        warnDrop();
        return;
    }
    Json object(json_object_new_object(), json_object_put);
    auto msg = object.get();
    field(msg, "type", usage ? "model.attempt" : "model.interrupted");
    field(msg, "trace_id", trace);
    field(msg, "request_id", ids[0]);
    field(msg, "session_id", ids[1]);
    field(msg, "tenant_id", ids[2]);
    field(msg, "user_id", ids[3]);
    field(msg, "purpose", ids[4]);
    auto name = str(get(j, "Model"));
    if (modelName(name))
        field(msg, "model", name);
    if (usage) {
        string execution = str(get(j, "RequestID"));
        if (!uuid(execution)) {
            warnDrop();
            return;
        }
        field(msg, "execution_id", execution);
        auto provider = str(get(j, "Provider")), response = str(get(j, "ResponseModel"));
        if (modelName(provider))
            field(msg, "provider", provider);
        if (modelName(response))
            field(msg, "response_model", response);
        field(msg, "outcome", json_object_get_boolean(get(j, "Failed")) ? "failed" : "succeeded");
        auto d = get(j, "Detail");
        if (json_object_get_int64(get(d, "TotalTokens")) > 0 || json_object_get_int64(get(d, "InputTokens")) > 0 ||
            json_object_get_int64(get(d, "OutputTokens")) > 0) {
            auto counts = json_object_new_object();
            for (auto [key, source] :
                 initializer_list<pair<const char *, const char *>>{{"input", "InputTokens"},
                                                                    {"output", "OutputTokens"},
                                                                    {"cached", "CachedTokens"},
                                                                    {"cache_read", "CacheReadTokens"},
                                                                    {"cache_write", "CacheCreationTokens"},
                                                                    {"reasoning", "ReasoningTokens"},
                                                                    {"total", "TotalTokens"}}) {
                auto n = get(d, source);
                if (json_object_is_type(n, json_type_int) && json_object_get_int64(n) >= 0)
                    json_object_object_add(counts, key, json_object_new_int64(json_object_get_int64(n)));
            }
            json_object_object_add(msg, "usage", counts);
        } else
            json_object_object_add(msg, "usage", nullptr);
    } else {
        auto outcome = str(get(j, "Outcome"));
        if (outcome != "failed" && outcome != "rejected" && outcome != "canceled")
            return;
        field(msg, "outcome", outcome);
        json_object_object_add(msg, "usage", nullptr);
    }
    auto observed =
        chrono::duration_cast<chrono::milliseconds>(chrono::system_clock::now().time_since_epoch()).count();
    json_object_object_add(msg, "observed_at_ms", json_object_new_int64(observed));
    json_object_object_add(msg, "version", json_object_new_int(1));
    auto bytes = json_object_to_json_string_ext(msg, JSON_C_TO_STRING_PLAIN);
    rd_kafka_poll(producer, 0);
    // Never block model delivery on queue capacity or broker acknowledgement.
    if (rd_kafka_producev(producer, RD_KAFKA_V_TOPIC(topic.c_str()), RD_KAFKA_V_KEY(ids[0].data(), ids[0].size()),
                          RD_KAFKA_V_VALUE((void *)bytes, strlen(bytes)), RD_KAFKA_V_MSGFLAGS(RD_KAFKA_MSG_F_COPY),
                          RD_KAFKA_V_END) != RD_KAFKA_RESP_ERR_NO_ERROR)
        warnDrop();
}
static void collect(const char *method, json_object *j) {
    const bool before = !strcmp(method, "request.intercept_before"), usage = !strcmp(method, "usage.handle");
    if (!before && !usage && strcmp(method, "request.complete"))
        return;
    auto trace = str(get(j, "TraceID"));
    if (!uuid(trace))
        return;
    auto now = Clock::now();
    while (!keep.empty() && keep.front().until <= now) {
        refs.erase(keep.front().trace);
        keep.pop_front();
    }
    auto match = refs.find(trace);
    if (before) {
        Fields ids;
        if (!fields(j, ids)) {
            ++ignored;
            return;
        }
        if (match != refs.end())
            return;
        if (keep.size() == maxRefs) {
            refs.erase(keep.front().trace);
            keep.pop_front();
            ++evicted;
        }
        keep.push_back(Meta{trace, ids, now + chrono::minutes(15)});
        refs.emplace(trace, prev(keep.end()));
        return;
    }
    if (match == refs.end())
        return;
    auto it = match->second;
    if (usage) {
        publish(it->account, trace, j, true);
        if (!json_object_get_boolean(get(j, "Failed")))
            it->success = true;
    } else {
        it->done = true;
        publish(it->account, trace, j, false);
    }
    if (it->done && it->success) {
        keep.erase(it);
        refs.erase(match);
    }
}
static void reply(Buffer *result, const char *s) {
    if (!result)
        return;
    size_t n = strlen(s);
    result->ptr = malloc(n);
    result->len = result->ptr ? n : 0;
    if (result->ptr)
        memcpy(result->ptr, s, n);
}
static int call(const char *method, const uint8_t *input, size_t len, Buffer *result) noexcept {
    if (!method || !result)
        return 1;
    bool reg = !strcmp(method, "plugin.register") || !strcmp(method, "plugin.reconfigure");
    try {
        if (reg) {
            lock_guard<mutex> lock(guard);
            connectKafka();
        } else if (input && len > 0 && len <= 262144) {
            unique_ptr<json_tokener, decltype(&json_tokener_free)> tok(json_tokener_new(), json_tokener_free);
            if (tok) {
                Json j(json_tokener_parse_ex(tok.get(), (const char *)input, (int)len), json_object_put);
                if (j && json_object_is_type(j.get(), json_type_object)) {
                    if (get(j.get(), "Body"))
                        ++bodies;
                    lock_guard<mutex> lock(guard);
                    collect(method, j.get());
                }
            }
        }
    } catch (...) {
        warnDrop();
    }
    reply(result, reg ? registration : !strcmp(method, "request.intercept_before") ? cleared : ok);
    return result->ptr ? 0 : 1;
}
static void shutdownPlugin() {
    lock_guard<mutex> lock(guard);
    if (producer) {
        if (rd_kafka_flush(producer, 2000) != RD_KAFKA_RESP_ERR_NO_ERROR)
            lost += rd_kafka_outq_len(producer);
        rd_kafka_destroy(producer);
        producer = nullptr;
    }
    fprintf(stderr, "pmausage delivered=%lu failed=%lu evicted=%lu ignored=%lu bodies=%lu\n", sent.load(),
            lost.load(), evicted.load(), ignored.load(), bodies.load());
    refs.clear();
    keep.clear();
}
} // namespace

extern "C" __attribute__((visibility("default"))) int cliproxy_plugin_init(const void *, Plugin *plugin) {
    if (!plugin)
        return 1;
    *plugin = {1, call, [](void *p, size_t) { std::free(p); }, shutdownPlugin};
    return 0;
}
