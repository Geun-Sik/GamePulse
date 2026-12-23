package dev.gamepulse;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

public final class LiveJob {
    static final long MINUTE = 60_000L;
    static final long OBSERVATION = 2 * MINUTE;
    static final long TOMBSTONE = 10 * MINUTE;
    static final OutputTag<Late> LATE = new OutputTag<Late>("late-tutorial-events") {};

    public static void main(String[] args) throws Exception {
        var source = KafkaSource.<Event>builder()
            .setBootstrapServers(required("KAFKA_BOOTSTRAP_SERVERS"))
            .setTopics("game.events.v1")
            .setGroupId(required("FLINK_KAFKA_GROUP"))
            .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
            .setDeserializer(new Decode())
            .build();
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(5_000L);
        env.getConfig().setAutoWatermarkInterval(250);
        var events = env.fromSource(source, WatermarkStrategy.<Event>forBoundedOutOfOrderness(Duration.ofSeconds(15))
                .withTimestampAssigner((event, previous) -> event.ts).withIdleness(Duration.ofSeconds(30)),
                "Kafka game.events.v1").uid("game-events-v1");
        var sessions = events.filter(e -> !"session_start".equals(e.type))
            .name("Tutorial events").uid("tutorial-filter-v1")
            .keyBy(e -> e.session).process(new Sessionize()).name("Tutorial session state").uid("session-v1");
        sessions.keyBy(new CohortKey())
            .process(new Sum()).name("Closed minute cohorts").uid("cohort-v1")
            .sinkTo(new PostgresSink<Cohort>(false)).name("PostgreSQL live cohorts").uid("live-db-v1");
        sessions.getSideOutput(LATE).sinkTo(new PostgresSink<Late>(true)).name("PostgreSQL late events").uid("late-db-v1");
        env.execute("GamePulse LiveOps");
    }

    static String required(String key) {
        String value = System.getenv(key);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing " + key);
        return value;
    }

    static long minute(long timestamp) { return Math.floorDiv(timestamp, MINUTE) * MINUTE; }
    static long closeAt(long timestamp) { return minute(timestamp) + MINUTE + OBSERVATION; }

    public static class Event {
        public String id, session, type, version, device;
        public long ts;
        public Event() {}
        boolean same(Event e) {
            return ts == e.ts && session.equals(e.session) && type.equals(e.type)
                && version.equals(e.version) && device.equals(e.device);
        }
    }

    public static class Late {
        public Event event;
        public long watermark;
        public Late() {}
        Late(Event event, long watermark) { this.event = event; this.watermark = watermark; }
    }

    public static class Cohort {
        public long minute, started, completed;
        public String version, device;
        public Cohort() {}
        Cohort(Event start, boolean completed) {
            minute = minute(start.ts);
            version = start.version;
            device = start.device;
            started = 1;
            this.completed = completed ? 1 : 0;
        }
    }

    public static class Decode implements KafkaRecordDeserializationSchema<Event> {
        private transient ObjectMapper mapper;
        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<Event> out) throws IOException {
            if (mapper == null) mapper = new ObjectMapper();
            try {
                JsonNode json = mapper.readTree(record.value());
                if (!json.isObject() || json.size() != 7 || !json.path("schema_version").isIntegralNumber()
                    || json.path("schema_version").asInt() != 1) throw new IllegalArgumentException("Invalid schema");
                Event e = new Event();
                e.id = uuid(json, "event_id");
                e.session = uuid(json, "session_id");
                e.type = field(json, "event_type");
                if (!java.util.Set.of("session_start", "tutorial_start", "tutorial_complete").contains(e.type))
                    throw new IllegalArgumentException("Invalid event type");
                e.version = field(json, "app_version");
                e.device = field(json, "device_family");
                String ts = field(json, "event_ts");
                if (!ts.endsWith("Z")) throw new IllegalArgumentException("Expected UTC timestamp");
                e.ts = Instant.parse(ts).toEpochMilli();
                if (record.key() == null || !e.session.equals(new String(record.key(), StandardCharsets.UTF_8)))
                    throw new IllegalArgumentException("Kafka key must be session_id");
                out.collect(e);
            } catch (RuntimeException ex) {
                throw new IOException("Invalid event at partition " + record.partition() + " offset " + record.offset(), ex);
            }
        }
        static String field(JsonNode json, String name) {
            var value = json.path(name);
            if (!value.isTextual() || value.textValue().isEmpty()) throw new IllegalArgumentException("Missing " + name);
            return value.textValue();
        }
        static String uuid(JsonNode json, String name) {
            String s = field(json, name);
            if (!UUID.fromString(s).toString().equals(s)) throw new IllegalArgumentException("Invalid " + name);
            return s;
        }
        @Override public TypeInformation<Event> getProducedType() { return TypeInformation.of(Event.class); }
    }

    public static class Sessionize extends KeyedProcessFunction<String, Event, Cohort> {
        private transient MapState<String, Event> byId;
        private transient ValueState<Event> start;
        private transient ValueState<Long> deadline, closedUntil;

        @Override
        public void open(org.apache.flink.api.common.functions.OpenContext context) {
            var state = getRuntimeContext();
            byId = state.getMapState(new MapStateDescriptor<>("session-event-ids", String.class, Event.class));
            start = state.getState(new ValueStateDescriptor<>("first-start", Event.class));
            deadline = state.getState(new ValueStateDescriptor<>("session-deadline", Long.class));
            closedUntil = state.getState(new ValueStateDescriptor<>("closed-until", Long.class));
        }

        @Override
        public void processElement(Event e, Context ctx, Collector<Cohort> out) throws Exception {
            long watermark = ctx.timerService().currentWatermark();
            var known = start.value();
            boolean isStart = e.type.equals("tutorial_start");
            if (closedUntil.value() != null || ((isStart || known == null) && closeAt(e.ts) <= watermark)) {
                ctx.output(LATE, new Late(e, watermark));
                return;
            }
            var prev = byId.get(e.id);
            if (prev != null) {
                if (!e.same(prev)) throw new IllegalArgumentException("Conflicting event_id within session: " + e.id);
                return;
            }
            byId.put(e.id, e);
            if (isStart && (known == null || e.ts < known.ts || (e.ts == known.ts && e.id.compareTo(known.id) < 0))) {
                start.update(e);
                known = e;
            }
            Long old = deadline.value();
            long next = known != null ? closeAt(known.ts) : Math.max(closeAt(e.ts), old == null ? Long.MIN_VALUE : old);
            if (old == null || old != next) {
                if (old != null) ctx.timerService().deleteEventTimeTimer(old);
                deadline.update(next);
                ctx.timerService().registerEventTimeTimer(next);
            }
        }

        @Override
        public void onTimer(long t, OnTimerContext ctx, Collector<Cohort> out) throws Exception {
            Long cleanup = closedUntil.value();
            if (cleanup != null && cleanup == t) {
                closedUntil.clear();
                return;
            }
            Event first = start.value();
            if (first != null) {
                boolean completed = false;
                for (Event event : byId.values()) {
                    if ("tutorial_complete".equals(event.type) && event.ts >= first.ts
                        && event.ts <= first.ts + OBSERVATION && event.version.equals(first.version)
                        && event.device.equals(first.device)) {
                        completed = true;
                        break;
                    }
                }
                out.collect(new Cohort(first, completed));
                closedUntil.update(t + TOMBSTONE);
                ctx.timerService().registerEventTimeTimer(t + TOMBSTONE);
            }
            byId.clear();
            start.clear();
            deadline.clear();
        }
    }

    public static class CohortKey implements KeySelector<Cohort, org.apache.flink.api.java.tuple.Tuple3<Long,String,String>> {
        @Override
        public org.apache.flink.api.java.tuple.Tuple3<Long,String,String> getKey(Cohort c) {
            return org.apache.flink.api.java.tuple.Tuple3.of(c.minute, c.version, c.device);
        }
    }

    public static class Sum extends KeyedProcessFunction<org.apache.flink.api.java.tuple.Tuple3<Long,String,String>, Cohort, Cohort> {
        private transient ValueState<Cohort> total;
        @Override
        public void open(org.apache.flink.api.common.functions.OpenContext context) {
            total = getRuntimeContext().getState(new ValueStateDescriptor<>("cohort-total", Cohort.class));
        }
        @Override
        public void processElement(Cohort row, Context ctx, Collector<Cohort> out) throws Exception {
            Cohort saved = total.value();
            if (saved == null) saved = row;
            else {
                saved.started += row.started;
                saved.completed += row.completed;
            }
            total.update(saved);
            ctx.timerService().registerEventTimeTimer(closeAt(row.minute));
        }
        @Override
        public void onTimer(long t, OnTimerContext ctx, Collector<Cohort> out) throws Exception {
            Cohort row = total.value();
            if (row != null) { out.collect(row); total.clear(); }
        }
    }
}
