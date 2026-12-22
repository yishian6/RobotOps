#include <fcntl.h>
#include <nlohmann/json.hpp>
#include <ros/callback_queue.h>
#include <ros/ros.h>
#include <sqlite3.h>
#include <sys/file.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <topic_tools/shape_shifter.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <regex>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

namespace {
using Json = nlohmann::json;
using Milliseconds = std::chrono::milliseconds;
using SteadyClock = std::chrono::steady_clock;
using WallClock = std::chrono::system_clock;

std::int64_t integer(std::string_view text) {
    std::int64_t value = 0;
    const auto result = std::from_chars(text.data(), text.data() + text.size(), value);
    if (result.ec != std::errc{} || result.ptr != text.data() + text.size() || value < 0) {
        throw std::invalid_argument("Expected a nonnegative integer");
    }
    return value;
}

std::int64_t now_ms() {
    return std::chrono::duration_cast<Milliseconds>(WallClock::now().time_since_epoch()).count();
}

bool valid_topic(const std::string& topic) {
    return topic.size() <= 256 && std::regex_match(topic, std::regex("/[A-Za-z0-9_/]+"));
}

void check(sqlite3* database, int result) {
    if (result != SQLITE_OK) {
        throw std::runtime_error(sqlite3_errmsg(database));
    }
}

class Statement {
public:
    Statement(sqlite3* database, const char* sql) : database_(database) {
        sqlite3_stmt* handle = nullptr;
        check(database_, sqlite3_prepare_v2(database_, sql, -1, &handle, nullptr));
        statement_.reset(handle);
    }

    void bind(int column, std::int64_t value) {
        check(database_, sqlite3_bind_int64(statement_.get(), column, value));
    }

    void bind(int column, std::optional<std::int64_t> value) {
        if (value) {
            bind(column, *value);
        } else {
            check(database_, sqlite3_bind_null(statement_.get(), column));
        }
    }

    void bind(int column, const std::string& value) {
        check(database_, sqlite3_bind_text(
            statement_.get(), column, value.c_str(), -1, SQLITE_TRANSIENT));
    }

    bool next() {
        const auto result = sqlite3_step(statement_.get());
        if (result == SQLITE_ROW) {
            return true;
        }
        if (result != SQLITE_DONE) {
            check(database_, result);
        }
        return false;
    }

    std::int64_t number(int column) const { return sqlite3_column_int64(statement_.get(), column); }

    std::string text(int column) const {
        return reinterpret_cast<const char*>(sqlite3_column_text(statement_.get(), column));
    }

private:
    sqlite3* database_;
    std::unique_ptr<sqlite3_stmt, decltype(&sqlite3_finalize)> statement_{nullptr, sqlite3_finalize};
};

class CollectorLock {
public:
    explicit CollectorLock(const std::string& path) {
        const auto lock_path = std::filesystem::weakly_canonical(path).string() + ".lock";
        handle_ = open(lock_path.c_str(), O_CREAT | O_RDWR | O_CLOEXEC, 0600);
        if (handle_ < 0) {
            throw std::system_error(errno, std::generic_category(), "Open fact database lock");
        }
        if (flock(handle_, LOCK_EX | LOCK_NB) != 0) {
            const auto error = errno;
            close(handle_);
            throw std::system_error(error, std::generic_category(), "Acquire fact database lock");
        }
    }

    ~CollectorLock() { close(handle_); }
    CollectorLock(const CollectorLock&) = delete;
    CollectorLock& operator=(const CollectorLock&) = delete;

private:
    int handle_;
};

struct Silence {
    std::string topic;
    std::optional<std::int64_t> last_message;
    Milliseconds elapsed, threshold;
};

class FactDatabase {
public:
    explicit FactDatabase(const std::string& path) {
        if (path.empty() || path == ":memory:" ||
            std::filesystem::path(path).filename() == "runtime.db") {
            throw std::invalid_argument("Provide a separate persistent ROS facts database");
        }
        sqlite3* handle = nullptr;
        const auto opened = sqlite3_open(path.c_str(), &handle);
        database_.reset(handle);
        if (!handle) {
            throw std::runtime_error("Unable to allocate SQLite connection");
        }
        check(handle, opened);
        check(handle, sqlite3_busy_timeout(handle, 2000));

        // An existing database must belong to this service, even when the filename is different.
        {
            Statement info(handle, "PRAGMA application_id");
            info.next();
            if (info.number(0) != 0x524F5346) {
                Statement tables(handle, "SELECT count(*) FROM sqlite_master");
                tables.next();
                if (info.number(0) != 0 || tables.number(0) != 0) {
                    throw std::invalid_argument("Database belongs to another application");
                }
            }
        }

        const auto execute = [handle](const char* sql) {
            check(handle, sqlite3_exec(handle, sql, nullptr, nullptr, nullptr));
        };
        execute(R"sql(
            PRAGMA journal_mode=WAL;
            BEGIN IMMEDIATE;
            PRAGMA application_id=1380930374;
            CREATE TABLE IF NOT EXISTS source (
                slot INTEGER PRIMARY KEY CHECK (slot = 1),
                id TEXT NOT NULL, app TEXT NOT NULL, topic TEXT NOT NULL
            );
        )sql");
        bool migrate;
        {
            Statement column(handle, R"sql(
                SELECT "notnull" FROM pragma_table_info('topic_silences')
                WHERE name = 'last_message_at_ms'
            )sql");
            migrate = column.next() && column.number(0) != 0;
        }
        if (migrate) {
            execute("ALTER TABLE topic_silences RENAME TO legacy_topic_silences");
        }
        execute(R"sql(
            CREATE TABLE IF NOT EXISTS topic_silences (
                sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                observed_at_ms INTEGER NOT NULL, last_message_at_ms INTEGER,
                silent_ms INTEGER NOT NULL, threshold_ms INTEGER NOT NULL
            );
        )sql");
        if (migrate) {
            // Retired rate observations must not become silences during schema upgrade.
            const bool has_rate = Statement(handle,
                "SELECT 1 FROM pragma_table_info('legacy_topic_silences') WHERE name='rate'").next();
            const std::string copy = "INSERT INTO topic_silences SELECT sequence, observed_at_ms, "
                "last_message_at_ms, silent_ms, threshold_ms FROM legacy_topic_silences";
            execute((copy + (has_rate ? " WHERE rate IS NULL" : "")).c_str());
            // Keep the old high-water mark, including any sequences whose rows were deleted.
            execute(R"sql(
                DELETE FROM sqlite_sequence WHERE name = 'topic_silences';
                UPDATE sqlite_sequence SET name = 'topic_silences' WHERE name = 'legacy_topic_silences';
                DROP TABLE legacy_topic_silences;
            )sql");
        }
        // Existing rows inherit the original source.topic. Never rewrite that fallback.
        if (!Statement(handle, "SELECT 1 FROM pragma_table_info('topic_silences') WHERE name='topic'").next()) {
            execute("ALTER TABLE topic_silences ADD COLUMN topic TEXT");
        }
        execute("COMMIT");
    }

    void bind_source(const std::string& app, const std::string& legacy_topic) {
        auto* handle = database_.get();
        Statement create_source(
            handle, "INSERT OR IGNORE INTO source VALUES (1, lower(hex(randomblob(16))), ?, ?)");
        create_source.bind(1, app);
        create_source.bind(2, legacy_topic);
        create_source.next();

        Statement source(handle, "SELECT id, app FROM source WHERE slot=1");
        if (!source.next() || source.text(1) != app) {
            throw std::invalid_argument("Facts database is already bound to another app");
        }
        source_ = {{"source_id", source.text(0)}, {"app_id", app}};
    }

    std::vector<Json> record_batch(const std::vector<Silence>& pending) {
        std::vector<Json> facts;
        if (pending.empty()) return facts;
        auto* db = database_.get();
        check(db, sqlite3_exec(db, "BEGIN IMMEDIATE", nullptr, nullptr, nullptr));
        try {
            const auto observed = now_ms();
            for (const auto& item : pending) facts.push_back(record(item, observed));
            check(db, sqlite3_exec(db, "COMMIT", nullptr, nullptr, nullptr));
        } catch (...) {
            sqlite3_exec(db, "ROLLBACK", nullptr, nullptr, nullptr);
            throw;
        }
        return facts;
    }

private:
    Json record(const Silence& item, std::int64_t observed_at_ms) {
        const auto& [topic, last_message_at_ms, silence, threshold] = item;
        Statement row(database_.get(), R"sql(
            INSERT INTO topic_silences (observed_at_ms, last_message_at_ms, silent_ms, threshold_ms, topic)
            VALUES (?, ?, ?, ?, ?)
        )sql");
        row.bind(1, observed_at_ms);
        row.bind(2, last_message_at_ms);
        row.bind(3, silence.count());
        row.bind(4, threshold.count());
        row.bind(5, topic);
        row.next();

        Json fact = source_;
        fact.update({
            {"topic", topic}, {"sequence", sqlite3_last_insert_rowid(database_.get())},
            {"kind", last_message_at_ms ? "topic_silent" : "topic_startup_timeout"},
            {"observed_at_ms", observed_at_ms},
            {"last_message_at_ms", last_message_at_ms ? Json(*last_message_at_ms) : Json(nullptr)},
            {"silent_ms", silence.count()}, {"threshold_ms", threshold.count()},
        });
        return fact;
    }

    std::unique_ptr<sqlite3, decltype(&sqlite3_close)> database_{nullptr, sqlite3_close};
    Json source_;
};

class FactPublisher {
public:
    explicit FactPublisher(const std::string& path) {
        if (path.empty() || path.size() >= sizeof(address_.sun_path)) {
            throw std::invalid_argument("Invalid Unix socket path");
        }
        address_.sun_family = AF_UNIX;
        std::memcpy(address_.sun_path, path.c_str(), path.size() + 1);
        handle_ = socket(AF_UNIX, SOCK_DGRAM | SOCK_CLOEXEC, 0);
        if (handle_ < 0) {
            throw std::system_error(errno, std::generic_category(), "Open ROS fact socket");
        }
    }

    ~FactPublisher() { close(handle_); }
    FactPublisher(const FactPublisher&) = delete;
    FactPublisher& operator=(const FactPublisher&) = delete;

    void publish(const Json& fact) const {
        const auto body = fact.dump();
        if (sendto(handle_, body.data(), body.size(), MSG_DONTWAIT,
                   reinterpret_cast<const sockaddr*>(&address_), sizeof(address_)) < 0) {
            ROS_WARN_STREAM_THROTTLE(10, "ROS notification failed: " << std::strerror(errno));
        }
    }

private:
    sockaddr_un address_{};
    int handle_;
};

class TopicObserver {
public:
    TopicObserver(ros::NodeHandle& node, const std::string& topic, Milliseconds threshold,
                  std::optional<Milliseconds> startup_timeout, SteadyClock::time_point started)
        : topic_(topic), threshold_(threshold), started_(started),
          startup_timeout_(startup_timeout),
          subscriber_(node.subscribe(topic, 1, &TopicObserver::receive, this)) {}

    void poll(SteadyClock::time_point now, std::vector<Silence>& pending) {
        const auto threshold = last_message_ ? std::optional(threshold_) : startup_timeout_;
        if (!threshold || recorded_) {
            return;
        }
        const auto silence = std::chrono::duration_cast<Milliseconds>(
            now - last_message_.value_or(started_));
        if (silence >= *threshold) {
            pending.push_back({topic_, last_message_at_ms_, silence, *threshold});
            recorded_ = true;
        }
    }

private:
    void receive(const topic_tools::ShapeShifter::ConstPtr&) {
        last_message_ = SteadyClock::now();
        last_message_at_ms_ = now_ms();
        recorded_ = false;
    }

    std::string topic_;
    Milliseconds threshold_;
    const SteadyClock::time_point started_;
    std::optional<Milliseconds> startup_timeout_;
    std::optional<SteadyClock::time_point> last_message_;
    std::optional<std::int64_t> last_message_at_ms_;
    bool recorded_ = false;
    ros::Subscriber subscriber_;
};

class TopicAcceptance {
public:
    TopicAcceptance(Milliseconds max_gap, Milliseconds window, Milliseconds timeout)
        : max_gap_(max_gap), window_(window), deadline_(SteadyClock::now() + timeout) {}

    void receive(const ros::MessageEvent<const topic_tools::ShapeShifter>& event) {
        const auto now = SteadyClock::now();
        if (now >= deadline_ || passed_) {
            return;
        }
        const auto& header = event.getConnectionHeaderPtr();
        if (!header) {
            return;
        }
        const auto caller = header->find("callerid");
        if (caller == header->end() || caller->second.empty()) {
            return;
        }
        const auto& publisher = caller->second;
        const auto latch = header->find("latching");
        if (latch != header->end() && latch->second == "1") {
            auto& previous = latched_connections_[publisher];
            if (previous != header) {
                // The replay on a new latched connection cannot establish new output.
                previous = header;
                return;
            }
        }
        const auto wall_ms = now_ms();
        const auto gap = now - last_;
        if (window_messages_ == 0 || publisher != publisher_ || gap > max_gap_) {
            first_ = now;
            first_ms_ = wall_ms;
            publisher_ = publisher;
            max_gap_seen_ = SteadyClock::duration::zero();
            window_messages_ = 0;
        } else {
            max_gap_seen_ = std::max(max_gap_seen_, gap);
        }
        ++messages_;
        ++window_messages_;
        last_ = now;
        last_ms_ = wall_ms;
        passed_ = now - first_ >= window_;
    }

    bool observing() const { return !passed_ && SteadyClock::now() < deadline_; }
    bool passed() const { return passed_; }

    Json observation() const {
        return {
            {"messages_observed", messages_}, {"window_messages", window_messages_},
            {"window_elapsed_ms", std::chrono::duration_cast<Milliseconds>(last_ - first_).count()},
            {"window_max_gap_ms", window_messages_ > 1
                ? Json(std::chrono::duration_cast<Milliseconds>(max_gap_seen_).count()) : Json(nullptr)},
            {"publisher", messages_ ? Json(publisher_) : Json(nullptr)},
            {"first_message_at_ms", messages_ ? Json(first_ms_) : Json(nullptr)},
            {"last_message_at_ms", messages_ ? Json(last_ms_) : Json(nullptr)},
        };
    }

private:
    Milliseconds max_gap_, window_;
    SteadyClock::time_point deadline_, first_{}, last_{};
    SteadyClock::duration max_gap_seen_{};
    std::string publisher_;
    std::map<std::string, boost::shared_ptr<ros::M_string>> latched_connections_;
    std::int64_t messages_ = 0, window_messages_ = 0, first_ms_ = 0, last_ms_ = 0;
    bool passed_ = false;
};

int verify_topic(const std::string& topic, std::int64_t gap, std::int64_t window, std::int64_t timeout) {
    if (!valid_topic(topic) || gap < 1 || gap > 86400000 ||
        window <= gap || timeout <= window || timeout > 604800000) {
        throw std::invalid_argument("Invalid Topic verification arguments");
    }
    TopicAcceptance check{Milliseconds(gap), Milliseconds(window), Milliseconds(timeout)};
    ros::CallbackQueue queue;
    ros::NodeHandle node;
    node.setCallbackQueue(&queue);
    auto subscription = node.subscribe(topic, 1, &TopicAcceptance::receive, &check);
    while (ros::ok() && check.observing()) {
        queue.callOne(ros::WallDuration(0.02));
    }
    if (!ros::ok()) {
        return 1;
    }
    std::cout << check.observation().dump() << std::endl;
    return check.passed() ? 0 : 3;
}

}  // namespace

int main(int argc, char** argv) {
    try {
        if (argc == 3 && std::string_view(argv[1]) == "--init-db") {
            CollectorLock lock(argv[2]);
            FactDatabase database(argv[2]);
            return 0;
        }
        ros::init(argc, argv, "robotops_ros1_facts", ros::init_options::AnonymousName);
        if (argc == 6 && std::string_view(argv[1]) == "--verify-topic") {
            return verify_topic(argv[2], integer(argv[3]), integer(argv[4]), integer(argv[5]));
        }
        if (argc < 6) {
            std::cerr << "Usage: robotops_ros1_facts (APP_ID /TOPIC | --config CONTRACT.json) SILENCE_MS SOCKET DATABASE"
                         " [--startup-timeout-ms MS] [--heartbeat-ms MS] [--topic /TOPIC SILENCE_MS [--startup-timeout-ms MS]]...\n"
                         "       robotops_ros1_facts --init-db DATABASE\n"
                         "       robotops_ros1_facts --verify-topic /TOPIC GAP_MS WINDOW_MS TIMEOUT_MS\n";
            return 2;
        }

        auto duration = [](const char* value) {
            const auto ms = integer(value);
            if (ms < 100 || ms > 86400000) {
                throw std::invalid_argument("Timeout must be 100..86400000 ms");
            }
            return Milliseconds(ms);
        };
        int pos = 6;
        auto startup = [&](std::optional<Milliseconds> fallback) {
            if (pos + 1 < argc && std::string_view(argv[pos]) == "--startup-timeout-ms") {
                pos += 2;
                return std::optional<Milliseconds>(duration(argv[pos - 1]));
            }
            return fallback;
        };
        struct Timing {
            Milliseconds silence;
            std::optional<Milliseconds> first;
        };
        const Timing defaults{duration(argv[3]), startup(std::nullopt)};
        Milliseconds heartbeat(5000);
        if (pos + 1 < argc && std::string_view(argv[pos]) == "--heartbeat-ms") {
            heartbeat = duration(argv[pos + 1]);
            pos += 2;
        }
        std::string app = argv[1];
        const bool from_contract = app == "--config";
        std::map<std::string, Timing> topics;
        if (from_contract) {
            std::ifstream input(argv[2]);
            if (!input) throw std::invalid_argument("Cannot open application contract");
            Json contract;
            input >> contract;
            app = contract.at("app_id").get<std::string>();
            const auto& publishers = contract.at("topic_publishers");
            if (!publishers.is_object() || publishers.empty()) {
                throw std::invalid_argument("Expected a non-empty topic_publishers object");
            }
            for (auto it = publishers.begin(); it != publishers.end(); ++it) {
                topics.emplace(it.key(), defaults);
            }
        } else {
            topics.emplace(argv[2], defaults);
        }
        std::set<std::string> overrides;
        while (pos < argc) {
            if (pos + 2 >= argc || std::string_view(argv[pos]) != "--topic") {
                throw std::invalid_argument("Expected --topic /TOPIC SILENCE_MS");
            }
            const std::string topic = argv[pos + 1];
            const auto silence = duration(argv[pos + 2]);
            pos += 3;
            const bool registered = topics.count(topic) != 0;
            if (registered != from_contract || !overrides.insert(topic).second) {
                throw std::invalid_argument("Duplicate or unregistered Topic: " + topic);
            }
            topics.insert_or_assign(topic, Timing{silence, startup(defaults.first)});
        }
        if (!std::regex_match(app, std::regex("[a-z][a-z0-9_-]{0,63}"))) {
            throw std::invalid_argument("Invalid application ID");
        }
        for (const auto& entry : topics) {
            if (!valid_topic(entry.first)) throw std::invalid_argument("Invalid Topic");
        }

        CollectorLock lock(argv[5]);
        FactDatabase database(argv[5]);
        database.bind_source(app, topics.begin()->first);
        FactPublisher publisher(argv[4]);
        ros::NodeHandle node;
        const auto started = SteadyClock::now();
        std::vector<std::unique_ptr<TopicObserver>> observers;
        for (const auto& [topic, timing] : topics) {
            observers.push_back(std::make_unique<TopicObserver>(
                node, topic, timing.silence, timing.first, started));
        }
        auto next_heartbeat = SteadyClock::now();
        std::vector<Silence> pending;
        ros::WallRate rate(50);
        while (ros::ok()) {
            ros::spinOnce();
            const auto now = SteadyClock::now();
            pending.clear();
            for (auto& observer : observers) observer->poll(now, pending);
            // Publish only after the complete polling round is durable.
            for (const auto& fact : database.record_batch(pending)) publisher.publish(fact);
            if (now >= next_heartbeat) {
                publisher.publish(Json{{"kind", "collector_heartbeat"}, {"app_id", app}});
                next_heartbeat = now + heartbeat;
            }
            rate.sleep();
        }
    } catch (const std::exception& error) {
        std::cerr << "ROS 1 fact collector: " << error.what() << '\n';
        return 1;
    }
}
