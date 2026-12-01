package com.apmosys.aks.Service;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import com.apmosys.aks.DTO.PaginatedLogsResponse;
import com.apmosys.aks.Utils.Common;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.FieldValue;
import co.elastic.clients.elasticsearch._types.FieldValue.Builder;
import co.elastic.clients.elasticsearch._types.SortOrder;
import co.elastic.clients.elasticsearch._types.Time;
import co.elastic.clients.elasticsearch._types.aggregations.DateHistogramAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.DateHistogramBucket;
import co.elastic.clients.elasticsearch._types.aggregations.FieldDateMath;
import co.elastic.clients.elasticsearch.core.OpenPointInTimeResponse;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import co.elastic.clients.elasticsearch.core.search.Hit;
import co.elastic.clients.util.ObjectBuilder;
import lombok.RequiredArgsConstructor;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.core.type.TypeReference;

@Service
@RequiredArgsConstructor
public class LogsService {

    private final ElasticsearchClient client;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final static Logger logger = LoggerFactory.getLogger(LogsService.class);

    private co.elastic.clients.elasticsearch._types.query_dsl.Query buildHostFilter(String hostName) {
        if (hostName == null || hostName.trim().isEmpty()) {
            return co.elastic.clients.elasticsearch._types.query_dsl.Query.of(q -> q.matchAll(m -> m));
        }
        return co.elastic.clients.elasticsearch._types.query_dsl.Query.of(q -> q
                .bool(b -> b
                        .should(s -> s.term(t -> t.field("host.hostname.keyword").value(hostName)))
                        .should(s -> s.term(t -> t.field("host.hostname").value(hostName)))
                        .should(s -> s.term(t -> t.field("host.name.keyword").value(hostName)))
                        .should(s -> s.term(t -> t.field("host.name").value(hostName)))
                        .should(s -> s.matchPhrase(m -> m.field("host.hostname").query(hostName)))
                        .should(s -> s.matchPhrase(m -> m.field("host.name").query(hostName)))
                        .should(s -> s.term(t -> t.field("kubernetes.node.name.keyword").value(hostName)))
                        .should(s -> s.term(t -> t.field("kubernetes.node.name").value(hostName)))
                        .minimumShouldMatch("1")));
    }

    public List<Map<String, Object>> getLogsOverTime(String startTimeStr, String endTimeStr) throws IOException {
        try {
            Instant start = Common.parseInstant(startTimeStr);
            Instant end = Common.parseInstant(endTimeStr);
            Duration duration = Duration.between(start, end);
            String intervalString = Common.getInterval(duration);

            SearchResponse<Void> response = client.search(s -> s
                    .index("logs-*")
                    .size(0)
                    .query(q -> q
                            .bool(b -> b
                                    .filter(f -> f
                                            .range(r -> r
                                                    .date(d -> d
                                                            .field("@timestamp")
                                                            .gte(start.toString())
                                                            .lte(end.toString())
                                                            .format("strict_date_optional_time")
                                                            .timeZone(Common.TIME_ZONE))))))
                    .aggregations("logs_over_time", a -> a
                            .dateHistogram(dh -> dh
                                    .field("@timestamp")
                                    .fixedInterval(t -> t.time(intervalString))
                                    .timeZone(Common.TIME_ZONE)
                                    .extendedBounds(eb -> eb
                                            .min(FieldDateMath.of(fdm -> fdm.value((double) start.toEpochMilli())))
                                            .max(FieldDateMath.of(fdm -> fdm.value((double) end.toEpochMilli())))))),
                    Void.class);

            return processResponse(response, intervalString);

        } catch (Exception e) {
            throw new IOException("Error fetching logs over time: " + e.getMessage(), e);
        }
    }

    public PaginatedLogsResponse getLogsByPage(String hostName, String startTimeStr,
            String endTimeStr, int page, int pageSize, Map<String, String> searchParams) throws IOException {
        try {
            // Elasticsearch limit: from + size cannot exceed 10,000
            int from = page * pageSize;
            if (from + pageSize > 10000) {
                logger.error("Pagination depth exceeds Elasticsearch limit of 10,000");
                throw new IllegalArgumentException("Pagination depth exceeds Elasticsearch limit of 10,000");
            }

            Instant start = Common.parseInstant(startTimeStr);
            Instant end = Common.parseInstant(endTimeStr);

            SearchResponse<Map> response = client.search(s -> s
                    .index("logs-*")
                    .from(from)
                    .size(pageSize)
                    .sort(sort -> sort.field(f -> f.field("@timestamp").order(SortOrder.Desc)))
                    .query(q -> q
                            .bool(b -> {
                                b.filter(buildHostFilter(hostName))
                                 .filter(f -> f.range(r -> r
                                        .date(d -> d
                                                .field("@timestamp")
                                                .gte(start.toString())
                                                .lte(end.toString())
                                                .format("strict_date_optional_time")
                                                .timeZone(Common.TIME_ZONE))));
                                
                                if (searchParams != null && !searchParams.isEmpty()) {
                                    searchParams.forEach((key, value) -> {
                                        b.must(m -> m.wildcard(w -> w
                                                .field(key)
                                                .value("*" + value + "*")
                                                .caseInsensitive(true)));
                                    });
                                }
                                return b;
                            })),
                    Map.class);

            List<Map<String, Object>> logs = response.hits().hits().stream()
                    .map(Hit::source)
                    .filter(Objects::nonNull)
                    .map(m -> (Map<String, Object>) m)
                    .map(this::parseMessageIfJson)
                    .map(this::flattenMap)
                    .collect(Collectors.toList());

            long total = response.hits().total().value();
            boolean hasMore = (from + pageSize) < total;

            return new PaginatedLogsResponse(logs, null, total, hasMore);

        } catch (Exception e) {
            throw new IOException("Error fetching logs: " + e.getMessage(), e);
        }
    }

    // public List<Map<String, Object>> getLogs(String startTimeStr, String endTimeStr, int size) throws IOException {
    //     try {
    //         Instant start = Common.parseInstant(startTimeStr);
    //         Instant end = Common.parseInstant(endTimeStr);
    // 
    //         SearchResponse<Map> response = client.search(s -> s
    //                 .index("logs-*")
    //                 .size(size)
    //                 .query(q -> q
    //                         .bool(b -> b
    //                                 .filter(f -> f
    //                                         .range(r -> r
    //                                                 .date(d -> d
    //                                                         .field("@timestamp")
    //                                                         .gte(start.toString())
    //                                                         .lte(end.toString())
    //                                                         .format("strict_date_optional_time")
    //                                                         .timeZone(Common.TIME_ZONE)))))),
    //                 Map.class);
    // 
    //         List<Map<String, Object>> logs = new ArrayList<>();
    //         for (var hit : response.hits().hits()) {
    //             if (hit.source() != null) {
    //                 Map<String, Object> source = (Map<String, Object>) hit.source();
    //                 source = parseMessageIfJson(source);
    //                 logs.add(flattenMap(source));
    //             }
    //         }
    //         return logs;
    // 
    //     } catch (Exception e) {
    //         throw new IOException("Error fetching logs: " + e.getMessage(), e);
    //     }
    // }

    private Map<String, Object> parseMessageIfJson(Map<String, Object> source) {
        if (source.containsKey("message") && source.get("message") instanceof String) {
            String message = (String) source.get("message");
            if (message.trim().startsWith("{") && message.trim().endsWith("}")) {
                try {
                    Map<String, Object> parsedMessage = objectMapper.readValue(message, new TypeReference<Map<String, Object>>() {});
                    Map<String, Object> newSource = new HashMap<>(source);
                    newSource.putAll(parsedMessage);
                    return newSource;
                } catch (Exception e) {
                    logger.error("Error parsing message: " + e.getMessage(), e);
                }
            }
        }
        return source;
    }

    private Map<String, Object> flattenMap(Map<String, Object> source) {
        Map<String, Object> flattened = new HashMap<>();
        flattenMapRecursive("", source, flattened);
        return flattened;
    }

    private void flattenMapRecursive(String prefix, Map<String, Object> source,
            Map<String, Object> flattened) {
        for (Map.Entry<String, Object> entry : source.entrySet()) {
            String key = prefix.isEmpty() ? entry.getKey()
                    : prefix + "." + entry.getKey();
            Object value = entry.getValue();

            if (value instanceof Map) {
                flattenMapRecursive(key, (Map<String, Object>) value, flattened);
            } else {
                flattened.put(key, value);
            }
        }
    }

    private List<Map<String, Object>> processResponse(SearchResponse<Void> response, String interval) {
        List<Map<String, Object>> result = new ArrayList<>();

        if (!response.aggregations().containsKey("logs_over_time")) {
            return result;
        }

        DateHistogramAggregate dateHistogram = response.aggregations().get("logs_over_time").dateHistogram();
        List<DateHistogramBucket> buckets = dateHistogram.buckets().array();

        for (DateHistogramBucket bucket : buckets) {
            long epochMillis = bucket.key();
            String timeBucketKey = Common.dateTimeFormatter.format(
                    ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.of(Common.TIME_ZONE)));

            Map<String, Object> dataPoint = new HashMap<>();
            String formattedTime = Common.formatTime(timeBucketKey, interval);

            dataPoint.put("time_bucket", formattedTime);
            dataPoint.put("doc_count", bucket.docCount());

            result.add(dataPoint);
        }

        return result;
    }
    public List<Map<String, Object>> getLogsByLevelOverTime(String hostName, String startTimeStr, String endTimeStr)
            throws IOException {
        try {
            Instant start = Common.parseInstant(startTimeStr);
            Instant end = Common.parseInstant(endTimeStr);
            Duration duration = Duration.between(start, end);
            String intervalString = Common.getInterval(duration);

            Map<String, co.elastic.clients.elasticsearch._types.query_dsl.Query> filtersMap = new HashMap<>();
            filtersMap.put("info_count", co.elastic.clients.elasticsearch._types.query_dsl.Query
                    .of(q -> q.bool(b -> b
                            .should(s -> s.term(t -> t.field("log.level").value("info")))
                            .should(s -> s.term(t -> t.field("log.level").value("INFO")))
                            .should(s -> s.term(t -> t.field("log.level.keyword").value("info")))
                            .should(s -> s.term(t -> t.field("log.level.keyword").value("INFO")))
                            .should(s -> s.term(t -> t.field("stream").value("stdout"))))));
            filtersMap.put("warn_count", co.elastic.clients.elasticsearch._types.query_dsl.Query
                    .of(q -> q.bool(b -> b
                            .should(s -> s.term(t -> t.field("log.level").value("warn")))
                            .should(s -> s.term(t -> t.field("log.level").value("warning")))
                            .should(s -> s.term(t -> t.field("log.level").value("WARN")))
                            .should(s -> s.term(t -> t.field("log.level").value("WARNING")))
                            .should(s -> s.term(t -> t.field("log.level.keyword").value("warn")))
                            .should(s -> s.term(t -> t.field("log.level.keyword").value("WARN"))))));
            filtersMap.put("error_count", co.elastic.clients.elasticsearch._types.query_dsl.Query
                    .of(q -> q.bool(b -> b
                            .should(s -> s.term(t -> t.field("log.level").value("error")))
                            .should(s -> s.term(t -> t.field("log.level").value("err")))
                            .should(s -> s.term(t -> t.field("log.level").value("ERROR")))
                            .should(s -> s.term(t -> t.field("log.level").value("ERR")))
                            .should(s -> s.term(t -> t.field("log.level.keyword").value("error")))
                            .should(s -> s.term(t -> t.field("log.level.keyword").value("ERROR")))
                            .should(s -> s.term(t -> t.field("stream").value("stderr"))))));

            SearchResponse<Void> response = client.search(s -> s
                    .index("logs-*")
                    .size(0)
                    .query(q -> q
                            .bool(b -> b
                                    .filter(buildHostFilter(hostName))
                                    .filter(f -> f
                                            .range(r -> r
                                                    .date(d -> d
                                                            .field("@timestamp")
                                                            .gte(start.toString())
                                                            .lte(end.toString())
                                                            .format("strict_date_optional_time")
                                                            .timeZone(Common.TIME_ZONE))))))
                    .aggregations("logs_over_time", a -> a
                            .dateHistogram(dh -> dh
                                    .field("@timestamp")
                                    .fixedInterval(t -> t.time(intervalString))
                                    .timeZone(Common.TIME_ZONE)
                                    .extendedBounds(eb -> eb
                                            .min(FieldDateMath.of(fdm -> fdm.value((double) start.toEpochMilli())))
                                            .max(FieldDateMath.of(fdm -> fdm.value((double) end.toEpochMilli())))))
                            .aggregations("log_levels", sub -> sub
                                    .filters(fs -> fs
                                            .filters(f -> f
                                                    .keyed(filtersMap))))),
                    Void.class);

            return processLevelResponse(response, intervalString);

        } catch (Exception e) {
            throw new IOException("Error fetching logs by level over time: " + e.getMessage(), e);
        }
    }

    private List<Map<String, Object>> processLevelResponse(SearchResponse<Void> response, String interval) {
        List<Map<String, Object>> result = new ArrayList<>();

        if (!response.aggregations().containsKey("logs_over_time")) {
            return result;
        }

        DateHistogramAggregate dateHistogram = response.aggregations().get("logs_over_time").dateHistogram();
        List<DateHistogramBucket> buckets = dateHistogram.buckets().array();

        for (DateHistogramBucket bucket : buckets) {
            long epochMillis = bucket.key();
            String timeBucketKey = Common.dateTimeFormatter.format(
                    ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.of(Common.TIME_ZONE)));

            Map<String, Object> dataPoint = new HashMap<>();
            String formattedTime = Common.formatTime(timeBucketKey, interval);

            dataPoint.put("time_bucket", formattedTime);
            // dataPoint.put("total_count", bucket.docCount());

            if (bucket.aggregations().containsKey("log_levels")) {
                Map<String, co.elastic.clients.elasticsearch._types.aggregations.FiltersBucket> levelBuckets = bucket
                        .aggregations().get("log_levels").filters().buckets().keyed();

                dataPoint.put("info_count", levelBuckets.containsKey("info_count") && levelBuckets.get("info_count") != null ? levelBuckets.get("info_count").docCount() : 0L);
                dataPoint.put("warn_count", levelBuckets.containsKey("warn_count") && levelBuckets.get("warn_count") != null ? levelBuckets.get("warn_count").docCount() : 0L);
                dataPoint.put("error_count", levelBuckets.containsKey("error_count") && levelBuckets.get("error_count") != null ? levelBuckets.get("error_count").docCount() : 0L);
            } else {
                dataPoint.put("info_count", 0L);
                dataPoint.put("warn_count", 0L);
                dataPoint.put("error_count", 0L);
            }

            result.add(dataPoint);
        }

        return result;
    }
}
