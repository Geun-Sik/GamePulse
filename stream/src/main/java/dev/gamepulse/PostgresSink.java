package dev.gamepulse;

import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;

final class PostgresSink<T> implements Sink<T> {
    private final boolean late;
    PostgresSink(boolean late) { this.late = late; }

    @Override
    public SinkWriter<T> createWriter(WriterInitContext context) throws IOException {
        try {
            return new Writer<>(late);
        } catch (SQLException ex) {
            throw new IOException("Could not initialize PostgreSQL writer", ex);
        }
    }

    private static final class Writer<T> implements SinkWriter<T> {
        private final Connection connection;
        private final PreparedStatement statement;
        Writer(boolean late) throws SQLException {
            connection = DriverManager.getConnection(LiveJob.required("PG_JDBC_URL"),
                LiveJob.required("PG_USER"), LiveJob.required("PG_PASSWORD"));
            try {
                statement = connection.prepareStatement(late ? """
                    INSERT INTO live.late_tutorial_events (event_id,event_ts,session_id,event_type,seen_watermark)
                    VALUES (?,?,?,?,?) ON CONFLICT (event_id) DO NOTHING
                    """ : """
                    INSERT INTO live.tutorial_cohorts (cohort_minute_utc,app_version,device_family,started,completed)
                    VALUES (?,?,?,?,?) ON CONFLICT (cohort_minute_utc,app_version,device_family)
                    DO UPDATE SET started=excluded.started, completed=excluded.completed
                    """);
            } catch (SQLException ex) {
                connection.close();
                throw ex;
            }
        }

        @Override
        public void write(T input, Context context) throws IOException {
            try {
                if (input instanceof LiveJob.Cohort c) {
                    statement.setObject(1, Instant.ofEpochMilli(c.minute).atOffset(ZoneOffset.UTC));
                    statement.setString(2, c.version);
                    statement.setString(3, c.device);
                    statement.setLong(4, c.started);
                    statement.setLong(5, c.completed);
                } else if (input instanceof LiveJob.Late l) {
                    statement.setObject(1, UUID.fromString(l.event.id));
                    statement.setObject(2, Instant.ofEpochMilli(l.event.ts).atOffset(ZoneOffset.UTC));
                    statement.setObject(3, UUID.fromString(l.event.session));
                    statement.setString(4, l.event.type);
                    statement.setObject(5, Instant.ofEpochMilli(l.watermark).atOffset(ZoneOffset.UTC));
                } else {
                    throw new IOException("Unsupported output");
                }
                statement.executeUpdate();
            } catch (SQLException ex) {
                throw new IOException("PostgreSQL write failed", ex);
            }
        }
        @Override public void flush(boolean endOfInput) {}
        @Override public void close() throws SQLException {
            try { statement.close(); } finally { connection.close(); }
        }
    }
}
