package com.apmosys.aks.Service;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import com.apmosys.aks.Utils.Common;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.SortOrder;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregate;
import co.elastic.clients.elasticsearch._types.aggregations.DateHistogramAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.DateHistogramBucket;
import co.elastic.clients.elasticsearch._types.aggregations.MultiTermsAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.MultiTermsBucket;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsBucket;
import co.elastic.clients.elasticsearch._types.aggregations.TopMetricsAggregate;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import lombok.RequiredArgsConstructor;

@Service
@RequiredArgsConstructor
public class ProxyService {

    private final ElasticsearchClient client;
    private final static Logger logger = LoggerFactory.getLogger(ProxyService.class);

    private static final List<String> HOST_FIELDS = List.of(
            "host.hostname.keyword",
            "host.name.keyword",
            "host.hostname",
            "host.name"
    );

    public List<Map<String, Object>> getNetworkProgrammingLatency(String hostName, String startTimeStr, String endTimeStr) throws IOException {
        try {
            Instant start = Common.parseInstant(startTimeStr);
            Instant end = Common.parseInstant(endTimeStr);
            Duration duration = Duration.between(start, end);
            String intervalString = Common.getInterval(duration);

            for (String hostField : HOST_FIELDS) {
                List<Map<String, Object>> result = executeNetworkProgrammingLatency(hostName, start, end, intervalString, hostField);
                if (result != null && !result.isEmpty()) {
                    return result;
                }
            }
            return new ArrayList<>();
        } catch (Exception e) {
            throw new IOException("Error fetching proxy network latencies: " + e.getMessage(), e);
        }
    }

    private List<Map<String, Object>> executeNetworkProgrammingLatency(String hostName, Instant start, Instant end,
            String intervalString, String hostField) {
        try {
            SearchResponse<Void> response = client.search(s -> s
                    .index("metrics-*")
                    .size(0)
                    .query(q -> q
                            .bool(b -> b
                                    .filter(f -> f.bool(hb -> hb
                                            .should(s1 -> s1.term(t -> t.field("host.hostname.keyword").value(hostName)))
                                            .should(s2 -> s2.term(t -> t.field("host.hostname").value(hostName)))
                                            .should(s3 -> s3.term(t -> t.field("host.name.keyword").value(hostName)))
                                            .should(s4 -> s4.term(t -> t.field("host.name").value(hostName)))
                                            .should(s5 -> s5.matchPhrase(mp -> mp.field("host.hostname").query(hostName)))
                                            .should(s6 -> s6.matchPhrase(mp -> mp.field("host.name").query(hostName)))
                                            .minimumShouldMatch("1")))
                                    .filter(f -> f.bool(db -> db
                                            .should(s1 -> s1.matchPhrase(mp -> mp.field("data_stream.dataset").query("kubernetes.proxy")))
                                            .should(s2 -> s2.matchPhrase(mp -> mp.field("event.dataset").query("kubernetes.proxy")))
                                            .should(s3 -> s3.term(t -> t.field("data_stream.dataset").value("kubernetes.proxy")))
                                            .should(s4 -> s4.term(t -> t.field("event.dataset").value("kubernetes.proxy")))
                                            .minimumShouldMatch("1")))
                                    .filter(f -> f
                                            .range(r -> r
                                                    .date(d -> d
                                                            .field("@timestamp")
                                                            .gte(start.toString())
                                                            .lte(end.toString())
                                                            .format("strict_date_optional_time"))))))
                    .aggregations("hosts", a -> a
                            .terms(t -> t
                                    .field(hostField)
                                    .size(10)
                                    .shardSize(25)
                                    .order(List.of(co.elastic.clients.util.NamedValue.of("_key", SortOrder.Asc))))
                            .aggregations("histogram", a2 -> a2
                                    .dateHistogram(dh -> dh
                                            .field("@timestamp")
                                            .fixedInterval(fi -> fi.time(intervalString))
                                            .timeZone("Asia/Kolkata")
                                            .extendedBounds(eb -> eb
                                                    .min(co.elastic.clients.elasticsearch._types.aggregations.FieldDateMath.of(fdm -> fdm.value((double) start.toEpochMilli())))
                                                    .max(co.elastic.clients.elasticsearch._types.aggregations.FieldDateMath.of(fdm -> fdm.value((double) end.toEpochMilli())))))
                                    .aggregations("2-bucket", a3 -> a3
                                            .filter(f -> f
                                                    .bool(b -> b
                                                            .filter(f2 -> f2
                                                                    .bool(b2 -> b2
                                                                            .should(sh -> sh
                                                                                    .exists(e -> e.field("kubernetes.proxy.sync.networkprogramming.duration.us.count")))
                                                                            .minimumShouldMatch("1")))))
                                            .aggregations("2-metric", a4 -> a4
                                                    .topMetrics(tm -> tm
                                                            .metrics(m -> m.field("kubernetes.proxy.sync.networkprogramming.duration.us.count"))
                                                            .size(1)
                                                            .sort(sort -> sort.field(f -> f.field("@timestamp").order(SortOrder.Desc))))))
                                    .aggregations("3-bucket", a3 -> a3
                                            .filter(f -> f
                                                    .bool(b -> b
                                                            .filter(f2 -> f2
                                                                    .bool(b2 -> b2
                                                                            .should(sh -> sh
                                                                                    .exists(e -> e.field("kubernetes.proxy.sync.networkprogramming.duration.us.sum")))
                                                                            .minimumShouldMatch("1")))))
                                            .aggregations("3-metric", a4 -> a4
                                                    .topMetrics(tm -> tm
                                                            .metrics(m -> m.field("kubernetes.proxy.sync.networkprogramming.duration.us.sum"))
                                                            .size(1)
                                                            .sort(sort -> sort.field(f -> f.field("@timestamp").order(SortOrder.Desc))))))
                            )
                    ),
                    Void.class);

            return processLatencyResponse(response, intervalString);
        } catch (Exception e) {
            logger.warn("Proxy network programming latency failed for hostField {}: {}", hostField, e.getMessage());
            return new ArrayList<>();
        }
    }

    private List<Map<String, Object>> processLatencyResponse(SearchResponse<Void> response, String intervalString) {
        List<Map<String, Object>> result = new ArrayList<>();

        if (response == null || response.aggregations() == null || !response.aggregations().containsKey("hosts")) {
            return result;
        }

        Aggregate aggVal = response.aggregations().get("hosts");
        if (aggVal == null || !aggVal.isSterms()) {
            return result;
        }

        StringTermsAggregate hostsAgg = aggVal.sterms();
        List<StringTermsBucket> hostBuckets = hostsAgg.buckets().array();

        for (StringTermsBucket hostBucket : hostBuckets) {
            String hostName = hostBucket.key().stringValue();

            if (!hostBucket.aggregations().containsKey("histogram")) {
                continue;
            }

            DateHistogramAggregate histoAgg = hostBucket.aggregations().get("histogram").dateHistogram();
            List<DateHistogramBucket> timeBuckets = histoAgg.buckets().array();

            for (DateHistogramBucket timeBucket : timeBuckets) {
                Long timestamp = timeBucket.key();

                Double count = 0.0;
                Double sum = 0.0;
                Double averageSeconds = 0.0;

                // Extract Count
                if (timeBucket.aggregations().containsKey("2-bucket")) {
                     var filterAggHolder = timeBucket.aggregations().get("2-bucket");
                     if (filterAggHolder.isFilter()) {
                         var filterAgg = filterAggHolder.filter();
                         if (filterAgg.aggregations().containsKey("2-metric")) {
                             var metricHolder = filterAgg.aggregations().get("2-metric");
                             if (metricHolder.isTopMetrics()) {
                                 TopMetricsAggregate tm = metricHolder.topMetrics();
                                 if (tm.top().size() > 0 && !tm.top().get(0).metrics().isEmpty()) {
                                     co.elastic.clients.elasticsearch._types.FieldValue val = tm.top().get(0).metrics().get("kubernetes.proxy.sync.networkprogramming.duration.us.count");
                                     if (val != null) {
                                         if (val.isDouble()) {
                                             count = val.doubleValue();
                                         } else if (val.isLong()) {
                                             count = (double) val.longValue();
                                         }
                                     }
                                 }
                             }
                         }
                     }
                }

                // Extract Sum
                if (timeBucket.aggregations().containsKey("3-bucket")) {
                     var filterAggHolder = timeBucket.aggregations().get("3-bucket");
                     if (filterAggHolder.isFilter()) {
                         var filterAgg = filterAggHolder.filter();
                         if (filterAgg.aggregations().containsKey("3-metric")) {
                             var metricHolder = filterAgg.aggregations().get("3-metric");
                             if (metricHolder.isTopMetrics()) {
                                 TopMetricsAggregate tm = metricHolder.topMetrics();
                                 if (tm.top().size() > 0 && !tm.top().get(0).metrics().isEmpty()) {
                                     co.elastic.clients.elasticsearch._types.FieldValue val = tm.top().get(0).metrics().get("kubernetes.proxy.sync.networkprogramming.duration.us.sum");
                                     if (val != null) {
                                         if (val.isDouble()) {
                                             sum = val.doubleValue();
                                         } else if (val.isLong()) {
                                             sum = (double) val.longValue();
                                         }
                                     }
                                 }
                             }
                         }
                     }
                }

                if (count != null && count > 0) {
                    averageSeconds = (sum / count) / 1_000_000.0;
                }

                Map<String, Object> dataPoint = new HashMap<>();

                String timeBucketKey = Common.dateTimeFormatter.format(
                        ZonedDateTime.ofInstant(Instant.ofEpochMilli(timestamp), ZoneId.of(Common.TIME_ZONE)));
                timeBucketKey = Common.formatTime(timeBucketKey, intervalString);

                dataPoint.put("host_name", hostName);
                dataPoint.put("time_bucket", timeBucketKey);
                dataPoint.put("latency_seconds", BigDecimal.valueOf(averageSeconds).setScale(3, RoundingMode.HALF_UP));

                dataPoint.put("raw_sum_us", sum);
                dataPoint.put("raw_count", count);

                result.add(dataPoint);
            }
        }
        return result;
    }

    public List<Map<String, Object>> getSyncProxyRulesLatency(String hostName, String startTimeStr, String endTimeStr) throws IOException {
        try {
            Instant start = Common.parseInstant(startTimeStr);
            Instant end = Common.parseInstant(endTimeStr);
            Duration duration = Duration.between(start, end);
            String intervalString = Common.getInterval(duration);

            for (String hostField : HOST_FIELDS) {
                List<Map<String, Object>> result = executeSyncProxyRulesLatency(hostName, start, end, intervalString, hostField);
                if (result != null && !result.isEmpty()) {
                    return result;
                }
            }
            return new ArrayList<>();
        } catch (Exception e) {
            throw new IOException("Error fetching sync proxy rules latencies: " + e.getMessage(), e);
        }
    }

    private List<Map<String, Object>> executeSyncProxyRulesLatency(String hostName, Instant start, Instant end,
            String intervalString, String hostField) {
        try {
            SearchResponse<Void> response = client.search(s -> s
                    .index("metrics-*")
                    .size(0)
                    .query(q -> q
                            .bool(b -> b
                                    .filter(f -> f.bool(hb -> hb
                                            .should(s1 -> s1.term(t -> t.field("host.hostname.keyword").value(hostName)))
                                            .should(s2 -> s2.term(t -> t.field("host.hostname").value(hostName)))
                                            .should(s3 -> s3.term(t -> t.field("host.name.keyword").value(hostName)))
                                            .should(s4 -> s4.term(t -> t.field("host.name").value(hostName)))
                                            .should(s5 -> s5.matchPhrase(mp -> mp.field("host.hostname").query(hostName)))
                                            .should(s6 -> s6.matchPhrase(mp -> mp.field("host.name").query(hostName)))
                                            .minimumShouldMatch("1")))
                                    .filter(f -> f.bool(db -> db
                                            .should(s1 -> s1.matchPhrase(mp -> mp.field("data_stream.dataset").query("kubernetes.proxy")))
                                            .should(s2 -> s2.matchPhrase(mp -> mp.field("event.dataset").query("kubernetes.proxy")))
                                            .should(s3 -> s3.term(t -> t.field("data_stream.dataset").value("kubernetes.proxy")))
                                            .should(s4 -> s4.term(t -> t.field("event.dataset").value("kubernetes.proxy")))
                                            .minimumShouldMatch("1")))
                                    .filter(f -> f
                                            .range(r -> r
                                                    .date(d -> d
                                                            .field("@timestamp")
                                                            .gte(start.toString())
                                                            .lte(end.toString())
                                                            .format("strict_date_optional_time"))))))
                    .aggregations("hosts", a -> a
                            .terms(t -> t
                                    .field(hostField)
                                    .size(10)
                                    .shardSize(25)
                                    .order(List.of(co.elastic.clients.util.NamedValue.of("_key", SortOrder.Asc))))
                            .aggregations("histogram", a2 -> a2
                                    .dateHistogram(dh -> dh
                                            .field("@timestamp")
                                            .fixedInterval(fi -> fi.time(intervalString))
                                            .timeZone("Asia/Kolkata")
                                            .extendedBounds(eb -> eb
                                                    .min(co.elastic.clients.elasticsearch._types.aggregations.FieldDateMath.of(fdm -> fdm.value((double) start.toEpochMilli())))
                                                    .max(co.elastic.clients.elasticsearch._types.aggregations.FieldDateMath.of(fdm -> fdm.value((double) end.toEpochMilli())))))
                                    .aggregations("2-bucket", a3 -> a3
                                            .filter(f -> f
                                                    .bool(b -> b
                                                            .filter(f2 -> f2
                                                                    .bool(b2 -> b2
                                                                            .should(sh -> sh
                                                                                    .exists(e -> e.field("kubernetes.proxy.sync.rules.duration.us.count")))
                                                                            .minimumShouldMatch("1")))))
                                            .aggregations("2-metric", a4 -> a4
                                                    .topMetrics(tm -> tm
                                                            .metrics(m -> m.field("kubernetes.proxy.sync.rules.duration.us.count"))
                                                            .size(1)
                                                            .sort(sort -> sort.field(f -> f.field("@timestamp").order(SortOrder.Desc))))))
                                    .aggregations("3-bucket", a3 -> a3
                                            .filter(f -> f
                                                    .bool(b -> b
                                                            .filter(f2 -> f2
                                                                    .bool(b2 -> b2
                                                                            .should(sh -> sh
                                                                                    .exists(e -> e.field("kubernetes.proxy.sync.rules.duration.us.sum")))
                                                                            .minimumShouldMatch("1")))))
                                            .aggregations("3-metric", a4 -> a4
                                                    .topMetrics(tm -> tm
                                                            .metrics(m -> m.field("kubernetes.proxy.sync.rules.duration.us.sum"))
                                                            .size(1)
                                                            .sort(sort -> sort.field(f -> f.field("@timestamp").order(SortOrder.Desc))))))
                            )
                    ),
                    Void.class);

            return processSyncRulesResponse(response, intervalString);
        } catch (Exception e) {
            logger.warn("Sync proxy rules latency failed for hostField {}: {}", hostField, e.getMessage());
            return new ArrayList<>();
        }
    }

    private List<Map<String, Object>> processSyncRulesResponse(SearchResponse<Void> response, String intervalString) {
        List<Map<String, Object>> result = new ArrayList<>();

        if (response == null || response.aggregations() == null || !response.aggregations().containsKey("hosts")) {
            return result;
        }

        Aggregate aggVal = response.aggregations().get("hosts");
        if (aggVal == null || !aggVal.isSterms()) {
            return result;
        }

        StringTermsAggregate hostsAgg = aggVal.sterms();
        List<StringTermsBucket> hostBuckets = hostsAgg.buckets().array();

        for (StringTermsBucket hostBucket : hostBuckets) {
            String hostName = hostBucket.key().stringValue();

            if (!hostBucket.aggregations().containsKey("histogram")) {
                continue;
            }

            DateHistogramAggregate histoAgg = hostBucket.aggregations().get("histogram").dateHistogram();
            List<DateHistogramBucket> timeBuckets = histoAgg.buckets().array();

            for (DateHistogramBucket timeBucket : timeBuckets) {
                Long timestamp = timeBucket.key();

                Double count = 0.0;
                Double sum = 0.0;
                Double averageSeconds = 0.0;

                if (timeBucket.aggregations().containsKey("2-bucket")) {
                     var filterAggHolder = timeBucket.aggregations().get("2-bucket");
                     if (filterAggHolder.isFilter()) {
                         var filterAgg = filterAggHolder.filter();
                         if (filterAgg.aggregations().containsKey("2-metric")) {
                             var metricHolder = filterAgg.aggregations().get("2-metric");
                             if (metricHolder.isTopMetrics()) {
                                 TopMetricsAggregate tm = metricHolder.topMetrics();
                                 if (tm.top().size() > 0 && !tm.top().get(0).metrics().isEmpty()) {
                                     co.elastic.clients.elasticsearch._types.FieldValue val = tm.top().get(0).metrics().get("kubernetes.proxy.sync.rules.duration.us.count");
                                     if (val != null) {
                                         if (val.isDouble()) {
                                             count = val.doubleValue();
                                         } else if (val.isLong()) {
                                             count = (double) val.longValue();
                                         }
                                     }
                                 }
                             }
                         }
                     }
                }

                if (timeBucket.aggregations().containsKey("3-bucket")) {
                     var filterAggHolder = timeBucket.aggregations().get("3-bucket");
                     if (filterAggHolder.isFilter()) {
                         var filterAgg = filterAggHolder.filter();
                         if (filterAgg.aggregations().containsKey("3-metric")) {
                             var metricHolder = filterAgg.aggregations().get("3-metric");
                             if (metricHolder.isTopMetrics()) {
                                 TopMetricsAggregate tm = metricHolder.topMetrics();
                                 if (tm.top().size() > 0 && !tm.top().get(0).metrics().isEmpty()) {
                                     co.elastic.clients.elasticsearch._types.FieldValue val = tm.top().get(0).metrics().get("kubernetes.proxy.sync.rules.duration.us.sum");
                                     if (val != null) {
                                         if (val.isDouble()) {
                                             sum = val.doubleValue();
                                         } else if (val.isLong()) {
                                             sum = (double) val.longValue();
                                         }
                                     }
                                 }
                             }
                         }
                     }
                }

                if (count != null && count > 0) {
                    averageSeconds = (sum / count) / 1_000_000.0;
                }

                Map<String, Object> dataPoint = new HashMap<>();

                String timeBucketKey = Common.dateTimeFormatter.format(
                        ZonedDateTime.ofInstant(Instant.ofEpochMilli(timestamp), ZoneId.of(Common.TIME_ZONE)));
                timeBucketKey = Common.formatTime(timeBucketKey, intervalString);

                dataPoint.put("host_name", hostName);
                dataPoint.put("time_bucket", timeBucketKey);
                dataPoint.put("latency_seconds", BigDecimal.valueOf(averageSeconds).setScale(3, RoundingMode.HALF_UP));
                dataPoint.put("raw_sum_us", sum);
                dataPoint.put("raw_count", count);

                result.add(dataPoint);
            }
        }
        return result;
    }

    public List<Map<String, Object>> getProxyCpuUsage(String hostName, String startTimeStr, String endTimeStr) throws IOException {
        try {
            Instant start = Common.parseInstant(startTimeStr);
            Instant end = Common.parseInstant(endTimeStr);
            Duration duration = Duration.between(start, end);
            String intervalString = Common.getInterval(duration);

            for (String hostField : HOST_FIELDS) {
                List<Map<String, Object>> result = executeProxyCpuUsage(hostName, start, end, intervalString, hostField);
                if (result != null && !result.isEmpty()) {
                    return result;
                }
            }
            return new ArrayList<>();
        } catch (Exception e) {
            throw new IOException("Error fetching proxy cpu usage: " + e.getMessage(), e);
        }
    }

    private List<Map<String, Object>> executeProxyCpuUsage(String hostName, Instant start, Instant end,
            String intervalString, String hostField) {
        try {
            SearchResponse<Void> response = client.search(s -> s
                    .index("metrics-*")
                    .size(0)
                    .query(q -> q
                            .bool(b -> b
                                    .filter(f -> f.bool(hb -> hb
                                            .should(s1 -> s1.term(t -> t.field("host.hostname.keyword").value(hostName)))
                                            .should(s2 -> s2.term(t -> t.field("host.hostname").value(hostName)))
                                            .should(s3 -> s3.term(t -> t.field("host.name.keyword").value(hostName)))
                                            .should(s4 -> s4.term(t -> t.field("host.name").value(hostName)))
                                            .should(s5 -> s5.matchPhrase(mp -> mp.field("host.hostname").query(hostName)))
                                            .should(s6 -> s6.matchPhrase(mp -> mp.field("host.name").query(hostName)))
                                            .minimumShouldMatch("1")))
                                    .filter(f -> f.bool(db -> db
                                            .should(s1 -> s1.matchPhrase(mp -> mp.field("data_stream.dataset").query("kubernetes.proxy")))
                                            .should(s2 -> s2.matchPhrase(mp -> mp.field("event.dataset").query("kubernetes.proxy")))
                                            .should(s3 -> s3.term(t -> t.field("data_stream.dataset").value("kubernetes.proxy")))
                                            .should(s4 -> s4.term(t -> t.field("event.dataset").value("kubernetes.proxy")))
                                            .minimumShouldMatch("1")))
                                    .filter(f -> f
                                            .range(r -> r
                                                    .date(d -> d
                                                            .field("@timestamp")
                                                            .gte(start.toString())
                                                            .lte(end.toString())
                                                            .format("strict_date_optional_time"))))))
                    .aggregations("hosts", a -> a
                            .terms(t -> t
                                    .field(hostField)
                                    .size(20)
                                    .order(List.of(co.elastic.clients.util.NamedValue.of("_key", SortOrder.Asc))))
                            .aggregations("histogram", a2 -> a2
                                    .dateHistogram(dh -> dh
                                            .field("@timestamp")
                                            .fixedInterval(fi -> fi.time(intervalString))
                                            .timeZone("Asia/Kolkata")
                                            .extendedBounds(eb -> eb
                                                    .min(co.elastic.clients.elasticsearch._types.aggregations.FieldDateMath.of(fdm -> fdm.value((double) start.toEpochMilli())))
                                                    .max(co.elastic.clients.elasticsearch._types.aggregations.FieldDateMath.of(fdm -> fdm.value((double) end.toEpochMilli())))))
                                    .aggregations("2-bucket", a3 -> a3
                                            .filter(f -> f
                                                    .bool(b -> b
                                                            .filter(f2 -> f2
                                                                    .bool(b2 -> b2
                                                                            .should(sh -> sh
                                                                                    .exists(e -> e.field("kubernetes.proxy.process.cpu.sec")))
                                                                            .minimumShouldMatch("1")))))
                                            .aggregations("2-metric", a4 -> a4
                                                    .topMetrics(tm -> tm
                                                            .metrics(m -> m.field("kubernetes.proxy.process.cpu.sec"))
                                                            .size(1)
                                                            .sort(sort -> sort.field(f -> f.field("@timestamp").order(SortOrder.Desc))))))
                            )
                    ),
                    Void.class);

            return processCpuUsageResponse(response, intervalString);
        } catch (Exception e) {
            logger.warn("Proxy cpu usage failed for hostField {}: {}", hostField, e.getMessage());
            return new ArrayList<>();
        }
    }

    private List<Map<String, Object>> processCpuUsageResponse(SearchResponse<Void> response, String intervalString) {
        List<Map<String, Object>> result = new ArrayList<>();

        if (response == null || response.aggregations() == null || !response.aggregations().containsKey("hosts")) {
            return result;
        }

        Aggregate aggVal = response.aggregations().get("hosts");
        if (aggVal == null || !aggVal.isSterms()) {
            return result;
        }

        StringTermsAggregate hostsAgg = aggVal.sterms();
        List<StringTermsBucket> hostBuckets = hostsAgg.buckets().array();

        for (StringTermsBucket hostBucket : hostBuckets) {
            String hostName = hostBucket.key().stringValue();

            if (!hostBucket.aggregations().containsKey("histogram")) {
                continue;
            }

            DateHistogramAggregate histoAgg = hostBucket.aggregations().get("histogram").dateHistogram();
            List<DateHistogramBucket> timeBuckets = histoAgg.buckets().array();

            Double previousValue = null;

            for (DateHistogramBucket timeBucket : timeBuckets) {
                Long timestamp = timeBucket.key();
                Double currentValue = null;
                Double delta = 0.0;

                if (timeBucket.aggregations().containsKey("2-bucket")) {
                     var filterAggHolder = timeBucket.aggregations().get("2-bucket");
                     if (filterAggHolder.isFilter()) {
                         var filterAgg = filterAggHolder.filter();
                         if (filterAgg.aggregations().containsKey("2-metric")) {
                             var metricHolder = filterAgg.aggregations().get("2-metric");
                             if (metricHolder.isTopMetrics()) {
                                 TopMetricsAggregate tm = metricHolder.topMetrics();
                                 if (tm.top().size() > 0 && !tm.top().get(0).metrics().isEmpty()) {
                                     co.elastic.clients.elasticsearch._types.FieldValue val = tm.top().get(0).metrics().get("kubernetes.proxy.process.cpu.sec");
                                     if (val != null) {
                                         if (val.isDouble()) {
                                             currentValue = val.doubleValue();
                                         } else if (val.isLong()) {
                                             currentValue = (double) val.longValue();
                                         }
                                     }
                                 }
                             }
                         }
                     }
                }

                if (currentValue != null) {
                    if (previousValue != null) {
                        delta = currentValue - previousValue;
                        if (delta < 0) {
                            delta = 0.0;
                        }
                    } else {
                        delta = 0.0;
                    }
                    previousValue = currentValue;
                }

                Map<String, Object> dataPoint = new HashMap<>();

                String timeBucketKey = Common.dateTimeFormatter.format(
                        ZonedDateTime.ofInstant(Instant.ofEpochMilli(timestamp), ZoneId.of(Common.TIME_ZONE)));
                timeBucketKey = Common.formatTime(timeBucketKey, intervalString);

                dataPoint.put("host_name", hostName);
                dataPoint.put("time_bucket", timeBucketKey);
                dataPoint.put("cpu_usage_seconds", BigDecimal.valueOf(delta).setScale(3, RoundingMode.HALF_UP));
                dataPoint.put("cumulative_cpu_seconds", currentValue);

                result.add(dataPoint);
            }
        }
        return result;
    }

    public List<Map<String, Object>> getProxyMemoryUsage(String hostName, String startTimeStr, String endTimeStr) throws IOException {
        try {
            Instant start = Common.parseInstant(startTimeStr);
            Instant end = Common.parseInstant(endTimeStr);
            Duration duration = Duration.between(start, end);
            String intervalString = Common.getInterval(duration);

            for (String hostField : HOST_FIELDS) {
                List<Map<String, Object>> result = executeProxyMemoryUsage(hostName, start, end, intervalString, hostField);
                if (result != null && !result.isEmpty()) {
                    return result;
                }
            }
            return new ArrayList<>();
        } catch (Exception e) {
            throw new IOException("Error fetching proxy memory usage: " + e.getMessage(), e);
        }
    }

    private List<Map<String, Object>> executeProxyMemoryUsage(String hostName, Instant start, Instant end,
            String intervalString, String hostField) {
        try {
            SearchResponse<Void> response = client.search(s -> s
                    .index("metrics-*")
                    .size(0)
                    .query(q -> q
                            .bool(b -> b
                                    .filter(f -> f.bool(hb -> hb
                                            .should(s1 -> s1.term(t -> t.field("host.hostname.keyword").value(hostName)))
                                            .should(s2 -> s2.term(t -> t.field("host.hostname").value(hostName)))
                                            .should(s3 -> s3.term(t -> t.field("host.name.keyword").value(hostName)))
                                            .should(s4 -> s4.term(t -> t.field("host.name").value(hostName)))
                                            .should(s5 -> s5.matchPhrase(mp -> mp.field("host.hostname").query(hostName)))
                                            .should(s6 -> s6.matchPhrase(mp -> mp.field("host.name").query(hostName)))
                                            .minimumShouldMatch("1")))
                                    .filter(f -> f.bool(db -> db
                                            .should(s1 -> s1.matchPhrase(mp -> mp.field("data_stream.dataset").query("kubernetes.proxy")))
                                            .should(s2 -> s2.matchPhrase(mp -> mp.field("event.dataset").query("kubernetes.proxy")))
                                            .should(s3 -> s3.term(t -> t.field("data_stream.dataset").value("kubernetes.proxy")))
                                            .should(s4 -> s4.term(t -> t.field("event.dataset").value("kubernetes.proxy")))
                                            .minimumShouldMatch("1")))
                                    .filter(f -> f
                                            .range(r -> r
                                                    .date(d -> d
                                                            .field("@timestamp")
                                                            .gte(start.toString())
                                                            .lte(end.toString())
                                                            .format("strict_date_optional_time"))))))
                    .aggregations("hosts", a -> a
                            .terms(t -> t
                                    .field(hostField)
                                    .size(10)
                                    .shardSize(25)
                                    .order(List.of(co.elastic.clients.util.NamedValue.of("_key", SortOrder.Asc))))
                            .aggregations("histogram", a2 -> a2
                                    .dateHistogram(dh -> dh
                                            .field("@timestamp")
                                            .fixedInterval(fi -> fi.time(intervalString))
                                            .timeZone("Asia/Kolkata")
                                            .extendedBounds(eb -> eb
                                                    .min(co.elastic.clients.elasticsearch._types.aggregations.FieldDateMath.of(fdm -> fdm.value((double) start.toEpochMilli())))
                                                    .max(co.elastic.clients.elasticsearch._types.aggregations.FieldDateMath.of(fdm -> fdm.value((double) end.toEpochMilli())))))
                                    .aggregations("avg_memory", a3 -> a3
                                            .avg(avg -> avg.field("kubernetes.proxy.process.memory.resident.bytes"))
                                    )
                            )
                    ),
                    Void.class);

            return processMemoryUsageResponse(response, intervalString);
        } catch (Exception e) {
            logger.warn("Proxy memory usage failed for hostField {}: {}", hostField, e.getMessage());
            return new ArrayList<>();
        }
    }

    private List<Map<String, Object>> processMemoryUsageResponse(SearchResponse<Void> response, String intervalString) {
        List<Map<String, Object>> result = new ArrayList<>();

        if (response == null || response.aggregations() == null || !response.aggregations().containsKey("hosts")) {
            return result;
        }

        Aggregate aggVal = response.aggregations().get("hosts");
        if (aggVal == null || !aggVal.isSterms()) {
            return result;
        }

        StringTermsAggregate hostsAgg = aggVal.sterms();
        List<StringTermsBucket> hostBuckets = hostsAgg.buckets().array();

        for (StringTermsBucket hostBucket : hostBuckets) {
            String hostName = hostBucket.key().stringValue();

            if (!hostBucket.aggregations().containsKey("histogram")) {
                continue;
            }

            DateHistogramAggregate histoAgg = hostBucket.aggregations().get("histogram").dateHistogram();
            List<DateHistogramBucket> timeBuckets = histoAgg.buckets().array();

            for (DateHistogramBucket timeBucket : timeBuckets) {
                Long timestamp = timeBucket.key();
                Double avgMemoryBytes = 0.0;

                if (timeBucket.aggregations().containsKey("avg_memory")) {
                    var aggHolder = timeBucket.aggregations().get("avg_memory");
                    if (aggHolder.isAvg() && aggHolder.avg() != null) {
                        avgMemoryBytes = aggHolder.avg().value();
                        if (Double.isNaN(avgMemoryBytes) || Double.isInfinite(avgMemoryBytes)) {
                            avgMemoryBytes = 0.0;
                        }
                    }
                }

                Map<String, Object> dataPoint = new HashMap<>();

                String timeBucketKey = Common.dateTimeFormatter.format(
                        ZonedDateTime.ofInstant(Instant.ofEpochMilli(timestamp), ZoneId.of(Common.TIME_ZONE)));
                timeBucketKey = Common.formatTime(timeBucketKey, intervalString);

                dataPoint.put("host_name", hostName);
                dataPoint.put("time_bucket", timeBucketKey);
                dataPoint.put("memory_bytes", BigDecimal.valueOf(avgMemoryBytes).setScale(0, RoundingMode.HALF_UP));

                result.add(dataPoint);
            }
        }
        return result;
    }

    public List<Map<String, Object>> getProxyRequestLatency(String hostName, String startTimeStr, String endTimeStr) throws IOException {
        try {
            Instant start = Common.parseInstant(startTimeStr);
            Instant end = Common.parseInstant(endTimeStr);
            Duration duration = Duration.between(start, end);
            String intervalString = Common.getInterval(duration);

            // 1. Try keyword fields
            List<Map<String, Object>> result = executeProxyRequestLatency(hostName, start, end, intervalString,
                    "kubernetes.proxy.host.keyword", "kubernetes.proxy.verb.keyword");
            if (result != null && !result.isEmpty()) {
                return result;
            }

            // 2. Fallback to base fields
            return executeProxyRequestLatency(hostName, start, end, intervalString,
                    "kubernetes.proxy.host", "kubernetes.proxy.verb");
        } catch (Exception e) {
            throw new IOException("Error fetching proxy request latencies: " + e.getMessage(), e);
        }
    }

    private List<Map<String, Object>> executeProxyRequestLatency(String hostName, Instant start, Instant end,
            String intervalString, String hostField, String verbField) {
        try {
            SearchResponse<Void> response = client.search(s -> s
                    .index("metrics-*")
                    .size(0)
                    .query(q -> q
                            .bool(b -> b
                                    .filter(f -> f.bool(hb -> hb
                                            .should(s1 -> s1.term(t -> t.field("host.hostname.keyword").value(hostName)))
                                            .should(s2 -> s2.term(t -> t.field("host.hostname").value(hostName)))
                                            .should(s3 -> s3.term(t -> t.field("host.name.keyword").value(hostName)))
                                            .should(s4 -> s4.term(t -> t.field("host.name").value(hostName)))
                                            .should(s5 -> s5.matchPhrase(mp -> mp.field("host.hostname").query(hostName)))
                                            .should(s6 -> s6.matchPhrase(mp -> mp.field("host.name").query(hostName)))
                                            .minimumShouldMatch("1")))
                                    .filter(f -> f.bool(db -> db
                                            .should(s1 -> s1.matchPhrase(mp -> mp.field("data_stream.dataset").query("kubernetes.proxy")))
                                            .should(s2 -> s2.matchPhrase(mp -> mp.field("event.dataset").query("kubernetes.proxy")))
                                            .should(s3 -> s3.term(t -> t.field("data_stream.dataset").value("kubernetes.proxy")))
                                            .should(s4 -> s4.term(t -> t.field("event.dataset").value("kubernetes.proxy")))
                                            .minimumShouldMatch("1")))
                                    .filter(f -> f
                                            .range(r -> r
                                                    .date(d -> d
                                                            .field("@timestamp")
                                                            .gte(start.toString())
                                                            .lte(end.toString())
                                                            .format("strict_date_optional_time"))))))
                    .aggregations("hosts", a -> a
                            .multiTerms(mt -> mt
                                    .terms(List.of(
                                        co.elastic.clients.elasticsearch._types.aggregations.MultiTermLookup.of(t -> t.field(hostField)),
                                        co.elastic.clients.elasticsearch._types.aggregations.MultiTermLookup.of(t -> t.field(verbField))
                                    ))
                                    .size(10)
                                    .order(List.of(co.elastic.clients.util.NamedValue.of("_key", SortOrder.Asc))))
                            .aggregations("histogram", a2 -> a2
                                    .dateHistogram(dh -> dh
                                            .field("@timestamp")
                                            .fixedInterval(fi -> fi.time(intervalString))
                                            .timeZone("Asia/Kolkata")
                                            .extendedBounds(eb -> eb
                                                    .min(co.elastic.clients.elasticsearch._types.aggregations.FieldDateMath.of(fdm -> fdm.value((double) start.toEpochMilli())))
                                                    .max(co.elastic.clients.elasticsearch._types.aggregations.FieldDateMath.of(fdm -> fdm.value((double) end.toEpochMilli())))))
                                    .aggregations("2-bucket", a3 -> a3
                                            .filter(f -> f
                                                    .bool(b -> b
                                                            .filter(f2 -> f2
                                                                    .bool(b2 -> b2
                                                                            .should(sh -> sh
                                                                                    .exists(e -> e.field("kubernetes.proxy.client.request.duration.us.sum")))
                                                                            .minimumShouldMatch("1")))))
                                            .aggregations("2-metric", a4 -> a4
                                                    .topMetrics(tm -> tm
                                                            .metrics(m -> m.field("kubernetes.proxy.client.request.duration.us.sum"))
                                                            .size(1)
                                                            .sort(sort -> sort.field(f -> f.field("@timestamp").order(SortOrder.Desc))))))
                                    .aggregations("3-bucket", a3 -> a3
                                            .filter(f -> f
                                                    .bool(b -> b
                                                            .filter(f2 -> f2
                                                                    .bool(b2 -> b2
                                                                            .should(sh -> sh
                                                                                    .exists(e -> e.field("kubernetes.proxy.client.request.duration.us.count")))
                                                                            .minimumShouldMatch("1")))))
                                            .aggregations("3-metric", a4 -> a4
                                                    .topMetrics(tm -> tm
                                                            .metrics(m -> m.field("kubernetes.proxy.client.request.duration.us.count"))
                                                            .size(1)
                                                            .sort(sort -> sort.field(f -> f.field("@timestamp").order(SortOrder.Desc))))))
                            )
                    ),
                    Void.class);

            return processRequestLatencyResponse(response, intervalString);
        } catch (Exception e) {
            logger.warn("Proxy request latency failed for fields {} and {}: {}", hostField, verbField, e.getMessage());
            return new ArrayList<>();
        }
    }

    private List<Map<String, Object>> processRequestLatencyResponse(SearchResponse<Void> response, String intervalString) {
        List<Map<String, Object>> result = new ArrayList<>();

        if (response == null || response.aggregations() == null || !response.aggregations().containsKey("hosts")) {
            return result;
        }

        Aggregate aggVal = response.aggregations().get("hosts");
        if (aggVal == null || !aggVal.isMultiTerms()) {
            return result;
        }

        co.elastic.clients.elasticsearch._types.aggregations.MultiTermsAggregate hostsAgg = aggVal.multiTerms();
        List<co.elastic.clients.elasticsearch._types.aggregations.MultiTermsBucket> hostBuckets = hostsAgg.buckets().array();

        for (co.elastic.clients.elasticsearch._types.aggregations.MultiTermsBucket hostBucket : hostBuckets) {
            List<co.elastic.clients.elasticsearch._types.FieldValue> keys = hostBucket.key();
            String host = keys.size() > 0 ? keys.get(0).stringValue() : "unknown";
            String verb = keys.size() > 1 ? keys.get(1).stringValue() : "unknown";
            String hostName = host + " " + verb;

            if (!hostBucket.aggregations().containsKey("histogram")) {
                continue;
            }

            DateHistogramAggregate histoAgg = hostBucket.aggregations().get("histogram").dateHistogram();
            List<DateHistogramBucket> timeBuckets = histoAgg.buckets().array();

            for (DateHistogramBucket timeBucket : timeBuckets) {
                Long timestamp = timeBucket.key();

                Double count = 0.0;
                Double sum = 0.0;
                Double averageMs = 0.0;

                if (timeBucket.aggregations().containsKey("2-bucket")) {
                     var filterAggHolder = timeBucket.aggregations().get("2-bucket");
                     if (filterAggHolder.isFilter()) {
                         var filterAgg = filterAggHolder.filter();
                         if (filterAgg.aggregations().containsKey("2-metric")) {
                             var metricHolder = filterAgg.aggregations().get("2-metric");
                             if (metricHolder.isTopMetrics()) {
                                 TopMetricsAggregate tm = metricHolder.topMetrics();
                                 if (tm.top().size() > 0 && !tm.top().get(0).metrics().isEmpty()) {
                                     co.elastic.clients.elasticsearch._types.FieldValue val = tm.top().get(0).metrics().get("kubernetes.proxy.client.request.duration.us.sum");
                                     if (val != null) {
                                         if (val.isDouble()) {
                                             sum = val.doubleValue();
                                         } else if (val.isLong()) {
                                             sum = (double) val.longValue();
                                         }
                                     }
                                 }
                             }
                         }
                     }
                }

                if (timeBucket.aggregations().containsKey("3-bucket")) {
                     var filterAggHolder = timeBucket.aggregations().get("3-bucket");
                     if (filterAggHolder.isFilter()) {
                         var filterAgg = filterAggHolder.filter();
                         if (filterAgg.aggregations().containsKey("3-metric")) {
                             var metricHolder = filterAgg.aggregations().get("3-metric");
                             if (metricHolder.isTopMetrics()) {
                                 TopMetricsAggregate tm = metricHolder.topMetrics();
                                 if (tm.top().size() > 0 && !tm.top().get(0).metrics().isEmpty()) {
                                     co.elastic.clients.elasticsearch._types.FieldValue val = tm.top().get(0).metrics().get("kubernetes.proxy.client.request.duration.us.count");
                                     if (val != null) {
                                         if (val.isDouble()) {
                                             count = val.doubleValue();
                                         } else if (val.isLong()) {
                                             count = (double) val.longValue();
                                         }
                                     }
                                 }
                             }
                         }
                     }
                }

                if (count != null && count > 0) {
                    averageMs = (sum / count) / 1000.0;
                }

                Map<String, Object> dataPoint = new HashMap<>();

                String timeBucketKey = Common.dateTimeFormatter.format(
                        ZonedDateTime.ofInstant(Instant.ofEpochMilli(timestamp), ZoneId.of(Common.TIME_ZONE)));
                timeBucketKey = Common.formatTime(timeBucketKey, intervalString);

                dataPoint.put("host_name", hostName);
                dataPoint.put("verb", verb);
                dataPoint.put("host", host);
                dataPoint.put("time_bucket", timeBucketKey);
                dataPoint.put("latency_ms", BigDecimal.valueOf(averageMs).setScale(3, RoundingMode.HALF_UP));

                result.add(dataPoint);
            }
        }
        return result;
    }

    public List<Map<String, Object>> getProxyProcessMetrics(String hostName, String startTimeStr, String endTimeStr) throws IOException {
        try {
            Instant start = Common.parseInstant(startTimeStr);
            Instant end = Common.parseInstant(endTimeStr);

            for (String hostField : HOST_FIELDS) {
                List<Map<String, Object>> result = executeProxyProcessMetrics(hostName, start, end, hostField);
                if (result != null && !result.isEmpty()) {
                    return result;
                }
            }
            return new ArrayList<>();
        } catch (Exception e) {
            throw new IOException("Error fetching proxy process metrics: " + e.getMessage(), e);
        }
    }

    private List<Map<String, Object>> executeProxyProcessMetrics(String hostName, Instant start, Instant end, String hostField) {
        try {
            SearchResponse<Void> response = client.search(s -> s
                    .index("metrics-*")
                    .size(0)
                    .query(q -> q
                            .bool(b -> b
                                    .filter(f -> f.bool(hb -> hb
                                            .should(s1 -> s1.term(t -> t.field("host.hostname.keyword").value(hostName)))
                                            .should(s2 -> s2.term(t -> t.field("host.hostname").value(hostName)))
                                            .should(s3 -> s3.term(t -> t.field("host.name.keyword").value(hostName)))
                                            .should(s4 -> s4.term(t -> t.field("host.name").value(hostName)))
                                            .should(s5 -> s5.matchPhrase(mp -> mp.field("host.hostname").query(hostName)))
                                            .should(s6 -> s6.matchPhrase(mp -> mp.field("host.name").query(hostName)))
                                            .minimumShouldMatch("1")))
                                    .filter(f -> f.bool(db -> db
                                            .should(s1 -> s1.matchPhrase(mp -> mp.field("data_stream.dataset").query("kubernetes.proxy")))
                                            .should(s2 -> s2.matchPhrase(mp -> mp.field("event.dataset").query("kubernetes.proxy")))
                                            .should(s3 -> s3.term(t -> t.field("data_stream.dataset").value("kubernetes.proxy")))
                                            .should(s4 -> s4.term(t -> t.field("event.dataset").value("kubernetes.proxy")))
                                            .minimumShouldMatch("1")))
                                    .filter(f -> f
                                            .range(r -> r
                                                    .date(d -> d
                                                            .field("@timestamp")
                                                            .gte(start.toString())
                                                            .lte(end.toString())
                                                            .format("strict_date_optional_time"))))))
                    .aggregations("hosts", a -> a
                            .terms(t -> t
                                    .field(hostField)
                                    .size(10)
                                    .shardSize(25)
                                    .order(List.of(co.elastic.clients.util.NamedValue.of("_key", SortOrder.Asc))))
                            .aggregations("1-bucket", a2 -> a2
                                    .filter(f -> f
                                            .bool(b -> b
                                                    .filter(f2 -> f2
                                                            .bool(b2 -> b2
                                                                            .should(sh -> sh
                                                                                    .exists(e -> e.field("kubernetes.proxy.process.fds.open.count")))
                                                                            .minimumShouldMatch("1")))))
                                    .aggregations("1-metric", a3 -> a3
                                            .topMetrics(tm -> tm
                                                    .metrics(m -> m.field("kubernetes.proxy.process.fds.open.count"))
                                                    .size(1)
                                                    .sort(sort -> sort.field(f -> f.field("@timestamp").order(SortOrder.Desc))))))
                            .aggregations("2-bucket", a2 -> a2
                                    .filter(f -> f
                                            .bool(b -> b
                                                    .filter(f2 -> f2
                                                            .bool(b2 -> b2
                                                                            .should(sh -> sh
                                                                                    .exists(e -> e.field("kubernetes.proxy.process.fds.max.count")))
                                                                            .minimumShouldMatch("1")))))
                                    .aggregations("2-metric", a3 -> a3
                                            .topMetrics(tm -> tm
                                                    .metrics(m -> m.field("kubernetes.proxy.process.fds.max.count"))
                                                    .size(1)
                                                    .sort(sort -> sort.field(f -> f.field("@timestamp").order(SortOrder.Desc))))))
                            .aggregations("3-bucket", a2 -> a2
                                    .filter(f -> f
                                            .bool(b -> b
                                                    .filter(f2 -> f2
                                                            .bool(b2 -> b2
                                                                            .should(sh -> sh
                                                                                    .exists(e -> e.field("kubernetes.proxy.process.memory.resident.bytes")))
                                                                            .minimumShouldMatch("1")))))
                                    .aggregations("3-metric", a3 -> a3
                                            .topMetrics(tm -> tm
                                                    .metrics(m -> m.field("kubernetes.proxy.process.memory.resident.bytes"))
                                                    .size(1)
                                                    .sort(sort -> sort.field(f -> f.field("@timestamp").order(SortOrder.Desc))))))
                             .aggregations("4-bucket", a2 -> a2
                                    .filter(f -> f
                                            .bool(b -> b
                                                    .filter(f2 -> f2
                                                            .bool(b2 -> b2
                                                                            .should(sh -> sh
                                                                                    .exists(e -> e.field("kubernetes.proxy.process.memory.virtual.bytes")))
                                                                            .minimumShouldMatch("1")))))
                                    .aggregations("4-metric", a3 -> a3
                                            .topMetrics(tm -> tm
                                                    .metrics(m -> m.field("kubernetes.proxy.process.memory.virtual.bytes"))
                                                    .size(1)
                                                    .sort(sort -> sort.field(f -> f.field("@timestamp").order(SortOrder.Desc))))))
                    ),
                    Void.class);

            return processProcessMetricsResponse(response);
        } catch (Exception e) {
            logger.warn("Proxy process metrics failed for hostField {}: {}", hostField, e.getMessage());
            return new ArrayList<>();
        }
    }

    private List<Map<String, Object>> processProcessMetricsResponse(SearchResponse<Void> response) {
        List<Map<String, Object>> result = new ArrayList<>();

        if (response == null || response.aggregations() == null || !response.aggregations().containsKey("hosts")) {
            return result;
        }

        Aggregate aggVal = response.aggregations().get("hosts");
        if (aggVal == null || !aggVal.isSterms()) {
            return result;
        }

        StringTermsAggregate hostsAgg = aggVal.sterms();
        List<StringTermsBucket> hostBuckets = hostsAgg.buckets().array();

        for (StringTermsBucket hostBucket : hostBuckets) {
            String hostName = hostBucket.key().stringValue();
            Map<String, Object> dataPoint = new HashMap<>();
            dataPoint.put("host_name", hostName);

            extractMetric(hostBucket, "1-bucket", "1-metric", "kubernetes.proxy.process.fds.open.count", dataPoint, "open_file_descriptors");
            extractMetric(hostBucket, "2-bucket", "2-metric", "kubernetes.proxy.process.fds.max.count", dataPoint, "max_file_descriptors");
            extractMetric(hostBucket, "3-bucket", "3-metric", "kubernetes.proxy.process.memory.resident.bytes", dataPoint, "resident_memory_bytes");
            extractMetric(hostBucket, "4-bucket", "4-metric", "kubernetes.proxy.process.memory.virtual.bytes", dataPoint, "virtual_memory_bytes");

            result.add(dataPoint);
        }
        return result;
    }

    private void extractMetric(StringTermsBucket hostBucket, String bucketName, String metricName, String fieldName, Map<String, Object> dataPoint, String mapKey) {
        if (hostBucket != null && hostBucket.aggregations() != null && hostBucket.aggregations().containsKey(bucketName)) {
            var filterAggHolder = hostBucket.aggregations().get(bucketName);
            if (filterAggHolder.isFilter()) {
                var filterAgg = filterAggHolder.filter();
                if (filterAgg.aggregations().containsKey(metricName)) {
                    var metricAggHolder = filterAgg.aggregations().get(metricName);
                    if (metricAggHolder.isTopMetrics()) {
                        TopMetricsAggregate tm = metricAggHolder.topMetrics();
                        if (tm.top().size() > 0 && !tm.top().get(0).metrics().isEmpty()) {
                            co.elastic.clients.elasticsearch._types.FieldValue val = tm.top().get(0).metrics().get(fieldName);
                            if (val != null) {
                                if (val.isDouble()) {
                                    dataPoint.put(mapKey, BigDecimal.valueOf(val.doubleValue()).setScale(0, RoundingMode.HALF_UP));
                                } else if (val.isLong()) {
                                     dataPoint.put(mapKey, val.longValue());
                                }
                            }
                        }
                    }
                }
            }
        }
        if (!dataPoint.containsKey(mapKey)) {
            dataPoint.put(mapKey, 0);
        }
    }

    public List<Map<String, Object>> getRequestsCounterRate(String hostName, String startTimeStr, String endTimeStr) throws IOException {
        try {
            Instant start = Common.parseInstant(startTimeStr);
            Instant end = Common.parseInstant(endTimeStr);
            Duration duration = Duration.between(start, end);
            String intervalString = Common.getInterval(duration);

            for (String hostField : HOST_FIELDS) {
                List<Map<String, Object>> result = executeRequestsCounterRate(hostName, start, end, intervalString,
                        hostField, "kubernetes.proxy.code.keyword", "kubernetes.proxy.method.keyword");
                if (result != null && !result.isEmpty()) {
                    return result;
                }
                result = executeRequestsCounterRate(hostName, start, end, intervalString,
                        hostField, "kubernetes.proxy.code", "kubernetes.proxy.method");
                if (result != null && !result.isEmpty()) {
                    return result;
                }
            }
            return new ArrayList<>();
        } catch (Exception e) {
            throw new IOException("Error fetching proxy requests counter rate: " + e.getMessage(), e);
        }
    }

    private List<Map<String, Object>> executeRequestsCounterRate(String hostName, Instant start, Instant end,
            String intervalString, String hostField, String codeField, String methodField) {
        try {
            SearchResponse<Void> response = client.search(s -> s
                    .index("metrics-*")
                    .size(0)
                    .query(q -> q
                            .bool(b -> b
                                    .filter(f -> f.bool(hb -> hb
                                            .should(s1 -> s1.term(t -> t.field("host.hostname.keyword").value(hostName)))
                                            .should(s2 -> s2.term(t -> t.field("host.hostname").value(hostName)))
                                            .should(s3 -> s3.term(t -> t.field("host.name.keyword").value(hostName)))
                                            .should(s4 -> s4.term(t -> t.field("host.name").value(hostName)))
                                            .should(s5 -> s5.matchPhrase(mp -> mp.field("host.hostname").query(hostName)))
                                            .should(s6 -> s6.matchPhrase(mp -> mp.field("host.name").query(hostName)))
                                            .minimumShouldMatch("1")))
                                    .filter(f -> f.bool(db -> db
                                            .should(s1 -> s1.matchPhrase(mp -> mp.field("data_stream.dataset").query("kubernetes.proxy")))
                                            .should(s2 -> s2.matchPhrase(mp -> mp.field("event.dataset").query("kubernetes.proxy")))
                                            .should(s3 -> s3.term(t -> t.field("data_stream.dataset").value("kubernetes.proxy")))
                                            .should(s4 -> s4.term(t -> t.field("event.dataset").value("kubernetes.proxy")))
                                            .minimumShouldMatch("1")))
                                    .filter(f -> f
                                            .range(r -> r
                                                    .date(d -> d
                                                            .field("@timestamp")
                                                            .gte(start.toString())
                                                            .lte(end.toString())
                                                            .format("strict_date_optional_time"))))))
                    .aggregations("hosts", a -> a
                            .multiTerms(mt -> mt
                                    .terms(List.of(
                                        co.elastic.clients.elasticsearch._types.aggregations.MultiTermLookup.of(t -> t.field(hostField)),
                                        co.elastic.clients.elasticsearch._types.aggregations.MultiTermLookup.of(t -> t.field(codeField)),
                                        co.elastic.clients.elasticsearch._types.aggregations.MultiTermLookup.of(t -> t.field(methodField))
                                    ))
                                    .size(10)
                                    .order(List.of(co.elastic.clients.util.NamedValue.of("_count", SortOrder.Desc))))
                            .aggregations("histogram", a2 -> a2
                                    .dateHistogram(dh -> dh
                                            .field("@timestamp")
                                            .fixedInterval(fi -> fi.time(intervalString))
                                            .timeZone("Asia/Kolkata")
                                            .extendedBounds(eb -> eb
                                                    .min(co.elastic.clients.elasticsearch._types.aggregations.FieldDateMath.of(fdm -> fdm.value((double) start.toEpochMilli())))
                                                    .max(co.elastic.clients.elasticsearch._types.aggregations.FieldDateMath.of(fdm -> fdm.value((double) end.toEpochMilli())))))
                                    .aggregations("2-bucket", a3 -> a3
                                            .filter(f -> f
                                                    .bool(b -> b
                                                            .filter(f2 -> f2
                                                                    .bool(b2 -> b2
                                                                            .should(sh -> sh
                                                                                    .exists(e -> e.field("kubernetes.proxy.client.request.count")))
                                                                            .minimumShouldMatch("1")))))
                                            .aggregations("2-metric", a4 -> a4
                                                    .topMetrics(tm -> tm
                                                            .metrics(m -> m.field("kubernetes.proxy.client.request.count"))
                                                            .size(1)
                                                            .sort(sort -> sort.field(f -> f.field("@timestamp").order(SortOrder.Desc))))))
                            )
                    ),
                    Void.class);

            return processRequestsRateResponse(response, intervalString);
        } catch (Exception e) {
            logger.warn("Proxy requests counter rate failed for hostField {}: {}", hostField, e.getMessage());
            return new ArrayList<>();
        }
    }

    public List<Map<String, Object>> getClientErrorResponsesRate(String hostName, String startTimeStr, String endTimeStr) throws IOException {
        try {
            Instant start = Common.parseInstant(startTimeStr);
            Instant end = Common.parseInstant(endTimeStr);
            Duration duration = Duration.between(start, end);
            String intervalString = Common.getInterval(duration);

            // 1. Try with kubernetes.proxy.host.keyword
            List<Map<String, Object>> result = executeClientErrorResponsesRate(hostName, start, end, intervalString,
                    "kubernetes.proxy.host.keyword", "kubernetes.proxy.code.keyword", "kubernetes.proxy.method.keyword");
            if (result != null && !result.isEmpty()) {
                return result;
            }

            // 2. Try with kubernetes.proxy.host
            result = executeClientErrorResponsesRate(hostName, start, end, intervalString,
                    "kubernetes.proxy.host", "kubernetes.proxy.code", "kubernetes.proxy.method");
            if (result != null && !result.isEmpty()) {
                return result;
            }

            // 3. Fallback across general host fields
            for (String hostField : HOST_FIELDS) {
                result = executeClientErrorResponsesRate(hostName, start, end, intervalString,
                        hostField, "kubernetes.proxy.code.keyword", "kubernetes.proxy.method.keyword");
                if (result != null && !result.isEmpty()) {
                    return result;
                }
                result = executeClientErrorResponsesRate(hostName, start, end, intervalString,
                        hostField, "kubernetes.proxy.code", "kubernetes.proxy.method");
                if (result != null && !result.isEmpty()) {
                    return result;
                }
            }
            return new ArrayList<>();
        } catch (Exception e) {
            throw new IOException("Error fetching proxy client error responses rate: " + e.getMessage(), e);
        }
    }

    private List<Map<String, Object>> executeClientErrorResponsesRate(String hostName, Instant start, Instant end,
            String intervalString, String hostField, String codeField, String methodField) {
        try {
            SearchResponse<Void> response = client.search(s -> s
                    .index("metrics-*")
                    .size(0)
                    .query(q -> q
                            .bool(b -> b
                                    .filter(f -> f.bool(hb -> hb
                                            .should(s1 -> s1.term(t -> t.field("host.hostname.keyword").value(hostName)))
                                            .should(s2 -> s2.term(t -> t.field("host.hostname").value(hostName)))
                                            .should(s3 -> s3.term(t -> t.field("host.name.keyword").value(hostName)))
                                            .should(s4 -> s4.term(t -> t.field("host.name").value(hostName)))
                                            .should(s5 -> s5.matchPhrase(mp -> mp.field("host.hostname").query(hostName)))
                                            .should(s6 -> s6.matchPhrase(mp -> mp.field("host.name").query(hostName)))
                                            .minimumShouldMatch("1")))
                                    .filter(f -> f.bool(db -> db
                                            .should(s1 -> s1.matchPhrase(mp -> mp.field("data_stream.dataset").query("kubernetes.proxy")))
                                            .should(s2 -> s2.matchPhrase(mp -> mp.field("event.dataset").query("kubernetes.proxy")))
                                            .should(s3 -> s3.term(t -> t.field("data_stream.dataset").value("kubernetes.proxy")))
                                            .should(s4 -> s4.term(t -> t.field("event.dataset").value("kubernetes.proxy")))
                                            .minimumShouldMatch("1")))
                                    .filter(f -> f.bool(cb -> cb
                                            .should(s1 -> s1.range(r -> r.term(t -> t.field("kubernetes.proxy.code").gte("400").lt("500"))))
                                            .should(s2 -> s2.range(r -> r.term(t -> t.field("kubernetes.proxy.code.keyword").gte("400").lt("500"))))
                                            .should(s3 -> s3.range(r -> r.number(n -> n.field("kubernetes.proxy.code").gte(400.0).lt(500.0))))
                                            .minimumShouldMatch("1")))
                                    .filter(f -> f
                                            .range(r -> r
                                                    .date(d -> d
                                                            .field("@timestamp")
                                                            .gte(start.toString())
                                                            .lte(end.toString())
                                                            .format("strict_date_optional_time"))))))
                    .aggregations("hosts", a -> a
                            .multiTerms(mt -> mt
                                    .terms(List.of(
                                        co.elastic.clients.elasticsearch._types.aggregations.MultiTermLookup.of(t -> t.field(hostField)),
                                        co.elastic.clients.elasticsearch._types.aggregations.MultiTermLookup.of(t -> t.field(codeField)),
                                        co.elastic.clients.elasticsearch._types.aggregations.MultiTermLookup.of(t -> t.field(methodField))
                                    ))
                                    .size(10)
                                    .order(List.of(co.elastic.clients.util.NamedValue.of("_key", SortOrder.Asc))))
                            .aggregations("histogram", a2 -> a2
                                    .dateHistogram(dh -> dh
                                            .field("@timestamp")
                                            .fixedInterval(fi -> fi.time(intervalString))
                                            .timeZone("Asia/Kolkata")
                                            .extendedBounds(eb -> eb
                                                    .min(co.elastic.clients.elasticsearch._types.aggregations.FieldDateMath.of(fdm -> fdm.value((double) start.toEpochMilli())))
                                                    .max(co.elastic.clients.elasticsearch._types.aggregations.FieldDateMath.of(fdm -> fdm.value((double) end.toEpochMilli())))))
                                    .aggregations("2-bucket", a3 -> a3
                                            .filter(f -> f
                                                    .bool(b -> b
                                                            .filter(f2 -> f2
                                                                    .bool(b2 -> b2
                                                                            .should(sh -> sh
                                                                                    .exists(e -> e.field("kubernetes.proxy.client.request.count")))
                                                                            .minimumShouldMatch("1")))))
                                            .aggregations("2-metric", a4 -> a4
                                                    .topMetrics(tm -> tm
                                                            .metrics(m -> m.field("kubernetes.proxy.client.request.count"))
                                                            .size(1)
                                                            .sort(sort -> sort.field(f -> f.field("@timestamp").order(SortOrder.Desc))))))
                            )
                    ),
                    Void.class);

            return processRequestsRateResponse(response, intervalString);
        } catch (Exception e) {
            logger.warn("Proxy client error responses rate failed for hostField {}: {}", hostField, e.getMessage());
            return new ArrayList<>();
        }
    }

    private List<Map<String, Object>> processRequestsRateResponse(SearchResponse<Void> response, String intervalString) {
        List<Map<String, Object>> result = new ArrayList<>();

        if (response == null || response.aggregations() == null || !response.aggregations().containsKey("hosts")) {
            return result;
        }

        Aggregate aggVal = response.aggregations().get("hosts");
        if (aggVal == null || !aggVal.isMultiTerms()) {
            return result;
        }

        co.elastic.clients.elasticsearch._types.aggregations.MultiTermsAggregate hostsAgg = aggVal.multiTerms();
        List<co.elastic.clients.elasticsearch._types.aggregations.MultiTermsBucket> hostBuckets = hostsAgg.buckets().array();

        for (co.elastic.clients.elasticsearch._types.aggregations.MultiTermsBucket hostBucket : hostBuckets) {
            List<co.elastic.clients.elasticsearch._types.FieldValue> keys = hostBucket.key();
            String hostName = keys.size() > 0 ? keys.get(0).stringValue() : "unknown";
            String code = keys.size() > 1 ? keys.get(1).stringValue() : "unknown";
            String method = keys.size() > 2 ? keys.get(2).stringValue() : "unknown";

            if (!hostBucket.aggregations().containsKey("histogram")) {
                continue;
            }

            DateHistogramAggregate histoAgg = hostBucket.aggregations().get("histogram").dateHistogram();
            List<DateHistogramBucket> timeBuckets = histoAgg.buckets().array();

            Double previousValue = null;
            long intervalSeconds = 60; // default 1m
            if ("1h".equals(intervalString)) {
                intervalSeconds = 3600;
            } else if ("1d".equals(intervalString)) {
                intervalSeconds = 86400;
            }

            for (DateHistogramBucket timeBucket : timeBuckets) {
                Long timestamp = timeBucket.key();
                Double currentValue = null;
                Double rate = 0.0;

                // Extract Current Value
                if (timeBucket.aggregations().containsKey("2-bucket")) {
                     var filterAggHolder = timeBucket.aggregations().get("2-bucket");
                     if (filterAggHolder.isFilter()) {
                         var filterAgg = filterAggHolder.filter();
                         if (filterAgg.aggregations().containsKey("2-metric")) {
                             var metricHolder = filterAgg.aggregations().get("2-metric");
                             if (metricHolder.isTopMetrics()) {
                                 TopMetricsAggregate tm = metricHolder.topMetrics();
                                 if (tm.top().size() > 0 && !tm.top().get(0).metrics().isEmpty()) {
                                     co.elastic.clients.elasticsearch._types.FieldValue val = tm.top().get(0).metrics().get("kubernetes.proxy.client.request.count");
                                     if (val != null) {
                                         if (val.isDouble()) {
                                             currentValue = val.doubleValue();
                                         } else if (val.isLong()) {
                                             currentValue = (double) val.longValue();
                                         }
                                     }
                                 }
                             }
                         }
                     }
                }

                if (currentValue != null) {
                    if (previousValue != null) {
                        double delta = currentValue - previousValue;
                        if (delta < 0) delta = 0;
                        rate = delta / intervalSeconds;
                    }
                    previousValue = currentValue;
                }

                Map<String, Object> dataPoint = new HashMap<>();

                String timeBucketKey = Common.dateTimeFormatter.format(
                        ZonedDateTime.ofInstant(Instant.ofEpochMilli(timestamp), ZoneId.of(Common.TIME_ZONE)));
                timeBucketKey = Common.formatTime(timeBucketKey, intervalString);

                dataPoint.put("host_name", hostName);
                dataPoint.put("code", code);
                dataPoint.put("method", method);
                dataPoint.put("time_bucket", timeBucketKey);
                dataPoint.put("request_rate_per_sec", BigDecimal.valueOf(rate).setScale(3, RoundingMode.HALF_UP));
                dataPoint.put("cumulative_count", currentValue);

                result.add(dataPoint);
            }
        }
        return result;
    }
}
