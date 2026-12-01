package com.apmosys.aks.Service;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import com.apmosys.aks.Utils.Common;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.SortOrder;
import co.elastic.clients.util.NamedValue;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregate;
import co.elastic.clients.elasticsearch._types.aggregations.DateHistogramAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.DateHistogramBucket;
import co.elastic.clients.elasticsearch._types.aggregations.FieldDateMath;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsBucket;
import co.elastic.clients.elasticsearch._types.aggregations.TopMetricsAggregate;
import co.elastic.clients.elasticsearch._types.mapping.RuntimeFieldType;
import co.elastic.clients.elasticsearch.core.SearchResponse;

import lombok.RequiredArgsConstructor;

@Service
@RequiredArgsConstructor
public class ClusterOverviewService {

        private final ElasticsearchClient client;

        private final static Logger logger = LoggerFactory.getLogger(ClusterOverviewService.class);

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
                                                .minimumShouldMatch("1")));
        }

        private co.elastic.clients.elasticsearch._types.query_dsl.Query buildDatasetFilter(String dataset) {
                return co.elastic.clients.elasticsearch._types.query_dsl.Query.of(q -> q
                                .bool(b -> b
                                                .should(s -> s.term(t -> t.field("data_stream.dataset.keyword").value(dataset)))
                                                .should(s -> s.term(t -> t.field("data_stream.dataset").value(dataset)))
                                                .should(s -> s.matchPhrase(m -> m.field("data_stream.dataset").query(dataset)))
                                                .should(s -> s.term(t -> t.field("event.dataset.keyword").value(dataset)))
                                                .should(s -> s.term(t -> t.field("event.dataset").value(dataset)))
                                                .should(s -> s.matchPhrase(m -> m.field("event.dataset").query(dataset)))
                                                .minimumShouldMatch("1")));
        }

        public List<Map<String, Object>> getMemoryUsageOverTime(String namespace, String hostName, String startTimeStr,
                        String endTimeStr)
                        throws IOException {
                try {
                        Instant start = Common.parseInstant(startTimeStr);
                        Instant end = Common.parseInstant(endTimeStr);
                        Duration duration = Duration.between(start, end);
                        String intervalString = Common.getInterval(duration);

                        SearchResponse<Void> response = client.search(s -> s
                                        .index("metrics-*")
                                        .size(0)
                                        .query(q -> q
                                                        .bool(b -> {
                                                                b.filter(f -> f
                                                                                .matchPhrase(mp -> mp.field("host.name")
                                                                                                .query(hostName)));
                                                                b.filter(f -> f
                                                                                .bool(b2 -> b2
                                                                                                .should(s1 -> s1.matchPhrase(
                                                                                                                mp -> mp.field("data_stream.dataset")
                                                                                                                                .query("kubernetes.container")))
                                                                                                .should(s2 -> s2.matchPhrase(
                                                                                                                mp -> mp.field("data_stream.dataset")
                                                                                                                                .query("kubernetes.state_node")))
                                                                                                .minimumShouldMatch(
                                                                                                                "1")));
                                                                b.filter(f -> f
                                                                                .range(r -> r
                                                                                                .date(d -> d
                                                                                                                .field("@timestamp")
                                                                                                                .gte(start.toString())
                                                                                                                .lte(end.toString())
                                                                                                                .format("strict_date_optional_time"))));
                                                                if (namespace != null && !namespace.isEmpty()) {
                                                                        b.filter(f -> f
                                                                                        .matchPhrase(mp -> mp.field(
                                                                                                        "kubernetes.namespace")
                                                                                                        .query(namespace)));
                                                                }
                                                                return b;
                                                        }))
                                        .aggregations("containers", a -> a
                                                        .terms(t -> t
                                                                        .field("container.id")
                                                                        .size(10000))
                                                        .aggregations("histogram", a2 -> a2
                                                                        .dateHistogram(dh -> dh
                                                                                        .field("@timestamp")
                                                                                        .fixedInterval(t -> t.time(
                                                                                                        intervalString))
                                                                                        .timeZone(Common.TIME_ZONE)
                                                                                        .extendedBounds(eb -> eb
                                                                                                        .min(FieldDateMath
                                                                                                                        .of(fdm -> fdm.value(
                                                                                                                                        (double) start.toEpochMilli())))
                                                                                                        .max(FieldDateMath
                                                                                                                        .of(fdm -> fdm.value(
                                                                                                                                        (double) end.toEpochMilli())))))
                                                                        .aggregations("container_filter", a3 -> a3
                                                                                        .filter(f -> f
                                                                                                        .bool(b -> b
                                                                                                                        .filter(f2 -> f2
                                                                                                                                        .bool(b2 -> b2
                                                                                                                                                        .should(s1 -> s1.term(
                                                                                                                                                                        t -> t
                                                                                                                                                                                        .field("data_stream.dataset")
                                                                                                                                                                                        .value("kubernetes.container")))
                                                                                                                                                        .minimumShouldMatch(
                                                                                                                                                                        "1")))))
                                                                                        .aggregations("memory_metric",
                                                                                                        a4 -> a4
                                                                                                                        .topMetrics(tm -> tm
                                                                                                                                        .metrics(m -> m
                                                                                                                                                        .field("kubernetes.container.memory.usage.bytes"))
                                                                                                                                        .size(1)
                                                                                                                                        .sort(sort -> sort
                                                                                                                                                        .field(f -> f.field(
                                                                                                                                                                        "@timestamp")
                                                                                                                                                                        .order(SortOrder.Desc)))))))),
                                        Void.class);

                        Map<String, Long> memoryUsedMap = processMemoryResponse(response, intervalString);
                        Map<String, Long> totalMemoryMap = getTotalMemoryUsage(start, end, intervalString);

                        return mergeMemoryMaps(memoryUsedMap, totalMemoryMap);

                } catch (Exception e) {
                        throw new IOException("Error fetching cluster memory usage: " + e.getMessage(), e);
                }
        }

        private Map<String, Long> getTotalMemoryUsage(Instant start, Instant end, String intervalString)
                        throws IOException {
                SearchResponse<Void> response = client.search(s -> s
                                .index("metrics-*")
                                .size(0)
                                .query(q -> q
                                                .bool(b -> b
                                                                .filter(f -> f
                                                                                .bool(b2 -> b2
                                                                                                .filter(f2 -> f2
                                                                                                                .bool(b3 -> b3))
                                                                                                .should(s2 -> s2.matchPhrase(
                                                                                                                mp -> mp.field("data_stream.dataset")
                                                                                                                                .query("kubernetes.container")))
                                                                                                .should(s3 -> s3.matchPhrase(
                                                                                                                mp -> mp.field("data_stream.dataset")
                                                                                                                                .query("kubernetes.state_node")))
                                                                                                .minimumShouldMatch(
                                                                                                                "1")))
                                                                .filter(f -> f
                                                                                .range(r -> r
                                                                                                .date(d -> d
                                                                                                                .field("@timestamp")
                                                                                                                .gte(start.toString())
                                                                                                                .lte(end.toString())
                                                                                                                .format("strict_date_optional_time"))))))
                                .aggregations("nodes", a -> a
                                                .terms(t -> t
                                                                .field("kubernetes.node.name.keyword")
                                                                .size(10000))
                                                .aggregations("histogram", a2 -> a2
                                                                .dateHistogram(dh -> dh
                                                                                .field("@timestamp")
                                                                                .fixedInterval(t -> t
                                                                                                .time(intervalString))
                                                                                .timeZone(Common.TIME_ZONE)
                                                                                .extendedBounds(eb -> eb
                                                                                                .min(FieldDateMath.of(
                                                                                                                fdm -> fdm.value(
                                                                                                                                (double) start.toEpochMilli())))
                                                                                                .max(FieldDateMath.of(
                                                                                                                fdm -> fdm.value(
                                                                                                                                (double) end.toEpochMilli())))))
                                                                .aggregations("node_filter", a3 -> a3
                                                                                .filter(f -> f
                                                                                                .bool(b -> b
                                                                                                                .filter(f2 -> f2
                                                                                                                                .bool(b2 -> b2
                                                                                                                                                .should(s1 -> s1.term(
                                                                                                                                                                t -> t
                                                                                                                                                                                .field("kubernetes.node.status.ready.keyword")
                                                                                                                                                                                .value("true")))
                                                                                                                                                .minimumShouldMatch(
                                                                                                                                                                "1")))
                                                                                                                .filter(f3 -> f3
                                                                                                                                .bool(b3 -> b3
                                                                                                                                                .should(s2 -> s2.term(
                                                                                                                                                                t -> t
                                                                                                                                                                                .field("data_stream.dataset")
                                                                                                                                                                                .value("kubernetes.state_node")))
                                                                                                                                                .minimumShouldMatch(
                                                                                                                                                                "1")))))
                                                                                .aggregations("total_memory_metric",
                                                                                                a4 -> a4
                                                                                                                .topMetrics(tm -> tm
                                                                                                                                .metrics(m -> m
                                                                                                                                                .field("kubernetes.node.memory.allocatable.bytes"))
                                                                                                                                .size(1)
                                                                                                                                .sort(sort -> sort
                                                                                                                                                .field(
                                                                                                                                                                f -> f.field("@timestamp")
                                                                                                                                                                                .order(SortOrder.Desc)))))))),
                                Void.class);

                return processTotalMemoryResponse(response, intervalString);
        }

        private Map<String, Long> processTotalMemoryResponse(SearchResponse<Void> response, String interval) {
                Map<String, Long> aggregatedTotalMemory = new TreeMap<>();

                if (!response.aggregations().containsKey("nodes")) {
                        return aggregatedTotalMemory;
                }

                StringTermsAggregate nodesAgg = response.aggregations().get("nodes").sterms();
                List<StringTermsBucket> nodeBuckets = nodesAgg.buckets().array();

                for (StringTermsBucket nodeBucket : nodeBuckets) {
                        if (!nodeBucket.aggregations().containsKey("histogram"))
                                continue;

                        DateHistogramAggregate histogram = nodeBucket.aggregations().get("histogram").dateHistogram();
                        List<DateHistogramBucket> timeBuckets = histogram.buckets().array();

                        for (DateHistogramBucket timeBucket : timeBuckets) {
                                long epochMillis = timeBucket.key();
                                String timeBucketKey = Common.dateTimeFormatter.format(
                                                ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis),
                                                                ZoneId.of(Common.TIME_ZONE)));
                                String formattedTime = Common.formatTime(timeBucketKey, interval);

                                if (!timeBucket.aggregations().containsKey("node_filter"))
                                        continue;

                                var filterAgg = timeBucket.aggregations().get("node_filter").filter();

                                if (!filterAgg.aggregations().containsKey("total_memory_metric"))
                                        continue;

                                TopMetricsAggregate topMetrics = filterAgg.aggregations().get("total_memory_metric")
                                                .topMetrics();

                                if (!topMetrics.top().isEmpty()) {
                                        var metricValue = topMetrics.top().get(0).metrics()
                                                        .get("kubernetes.node.memory.allocatable.bytes");
                                        if (metricValue != null) {
                                                long memoryBytes = 0;
                                                if (metricValue.isDouble()) {
                                                        memoryBytes = (long) metricValue.doubleValue();
                                                } else if (metricValue.isLong()) {
                                                        memoryBytes = metricValue.longValue();
                                                } else {
                                                        try {
                                                                memoryBytes = Long.parseLong(
                                                                                metricValue._get().toString());
                                                        } catch (Exception e) {
                                                                logger.error("Error parsing memory bytes: "
                                                                                + e.getMessage(), e);
                                                        }
                                                }

                                                aggregatedTotalMemory.merge(formattedTime, memoryBytes, Long::sum);
                                        }
                                }
                        }
                }
                return aggregatedTotalMemory;
        }

        private List<Map<String, Object>> mergeMemoryMaps(Map<String, Long> used, Map<String, Long> total) {

                List<String> sortedKeys = new ArrayList<>();
                sortedKeys.addAll(used.keySet());
                for (String k : total.keySet()) {
                        if (!used.containsKey(k))
                                sortedKeys.add(k);
                }
                sortedKeys.sort(String::compareTo);

                List<Map<String, Object>> result = new ArrayList<>();
                for (String key : sortedKeys) {
                        Map<String, Object> dataPoint = new HashMap<>();
                        dataPoint.put("time_bucket", key);
                        dataPoint.put("memory_used_bytes", used.getOrDefault(key, 0L));
                        dataPoint.put("total_memory_bytes", total.getOrDefault(key, 0L));
                        result.add(dataPoint);
                }
                return result;
        }

        private Map<String, Long> processMemoryResponse(SearchResponse<Void> response, String interval) {
                Map<String, Long> aggregatedMemory = new TreeMap<>();

                if (!response.aggregations().containsKey("containers")) {
                        return aggregatedMemory;
                }

                StringTermsAggregate containersAgg = response.aggregations().get("containers").sterms();
                List<StringTermsBucket> containerBuckets = containersAgg.buckets().array();

                for (StringTermsBucket containerBucket : containerBuckets) {
                        if (!containerBucket.aggregations().containsKey("histogram"))
                                continue;

                        DateHistogramAggregate histogram = containerBucket.aggregations().get("histogram")
                                        .dateHistogram();
                        List<DateHistogramBucket> timeBuckets = histogram.buckets().array();

                        for (DateHistogramBucket timeBucket : timeBuckets) {
                                long epochMillis = timeBucket.key();
                                String timeBucketKey = Common.dateTimeFormatter.format(
                                                ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis),
                                                                ZoneId.of(Common.TIME_ZONE)));
                                String formattedTime = Common.formatTime(timeBucketKey, interval);

                                if (!timeBucket.aggregations().containsKey("container_filter"))
                                        continue;

                                var filterAgg = timeBucket.aggregations().get("container_filter").filter();

                                if (!filterAgg.aggregations().containsKey("memory_metric"))
                                        continue;

                                TopMetricsAggregate topMetrics = filterAgg.aggregations().get("memory_metric")
                                                .topMetrics();

                                if (!topMetrics.top().isEmpty()) {

                                        var metricValue = topMetrics.top().get(0).metrics()
                                                        .get("kubernetes.container.memory.usage.bytes");
                                        if (metricValue != null) {
                                                long memoryBytes = 0;
                                                if (metricValue.isDouble()) {
                                                        memoryBytes = (long) metricValue.doubleValue();
                                                } else if (metricValue.isLong()) {
                                                        memoryBytes = metricValue.longValue();
                                                } else {
                                                        try {
                                                                memoryBytes = Long.parseLong(
                                                                                metricValue._get().toString());
                                                        } catch (Exception e) {
                                                                logger.error("Error parsing memory bytes: "
                                                                                + e.getMessage(), e);
                                                        }
                                                }

                                                aggregatedMemory.merge(formattedTime, memoryBytes, Long::sum);
                                        }
                                }
                        }
                }

                // Convert to list of maps
                // List<Map<String, Object>> result = new ArrayList<>();
                // for (Map.Entry<String, Long> entry : aggregatedMemory.entrySet()) {
                // Map<String, Object> dataPoint = new HashMap<>();
                // dataPoint.put("time_bucket", entry.getKey());
                // dataPoint.put("memory_used_bytes", entry.getValue());
                // // dataPoint.put("container_count", containerCounts.get(entry.getKey())); //
                // Optional: might be useful for debugging
                // result.add(dataPoint);
                // }

                return aggregatedMemory;
        }

        public List<Map<String, Object>> getCoresUsageOverTime(String nameSpace, String hostName, String startTimeStr,
                        String endTimeStr)
                        throws IOException {
                try {
                        Instant start = Common.parseInstant(startTimeStr);
                        Instant end = Common.parseInstant(endTimeStr);
                        Duration duration = Duration.between(start, end);
                        String intervalString = Common.getInterval(duration);

                        Map<String, Long> coresUsedMap = getCoresUsed(nameSpace, hostName, start, end, intervalString);
                        Map<String, Double> totalCoresMap = getTotalCoresUsage(start, end, intervalString);

                        return mergeCoresMaps(coresUsedMap, totalCoresMap);

                } catch (Exception e) {
                        throw new IOException("Error fetching cluster cores usage: " + e.getMessage(), e);
                }
        }

        private List<Map<String, Object>> mergeCoresMaps(Map<String, Long> used, Map<String, Double> total) {
                List<String> sortedKeys = new ArrayList<>();
                sortedKeys.addAll(used.keySet());
                for (String k : total.keySet()) {
                        if (!used.containsKey(k))
                                sortedKeys.add(k);
                }
                sortedKeys.sort(String::compareTo);

                List<Map<String, Object>> result = new ArrayList<>();
                for (String key : sortedKeys) {
                        Map<String, Object> dataPoint = new HashMap<>();
                        dataPoint.put("time_bucket", key);
                        dataPoint.put("cores_used_nanocores", used.getOrDefault(key, 0L));
                        dataPoint.put("total_cores_allocatable", total.getOrDefault(key, 0.0));
                        result.add(dataPoint);
                }
                return result;
        }

        private Map<String, Long> getCoresUsed(String namespace, String hostName, Instant start, Instant end,
                        String intervalString) throws IOException {
                SearchResponse<Void> response = client.search(s -> s
                                .index("metrics-*")
                                .size(0)
                                .query(q -> q
                                                .bool(b -> {
                                                        b.filter(f -> f
                                                                        .matchPhrase(mp -> mp.field("host.name")
                                                                                        .query(hostName)));
                                                        b.filter(f -> f
                                                                        .bool(b2 -> b2
                                                                                        .should(s1 -> s1.matchPhrase(
                                                                                                        mp -> mp.field("data_stream.dataset")
                                                                                                                        .query("kubernetes.container")))
                                                                                        .should(s2 -> s2.matchPhrase(
                                                                                                        mp -> mp.field("data_stream.dataset")
                                                                                                                        .query("kubernetes.state_node")))
                                                                                        .minimumShouldMatch(
                                                                                                        "1")));
                                                        b.filter(f -> f
                                                                        .range(r -> r
                                                                                        .date(d -> d
                                                                                                        .field("@timestamp")
                                                                                                        .gte(start.toString())
                                                                                                        .lte(end.toString())
                                                                                                        .format("strict_date_optional_time"))));
                                                        if (namespace != null && !namespace.isEmpty()) {
                                                                b.filter(f -> f
                                                                                .matchPhrase(mp -> mp.field(
                                                                                                "kubernetes.namespace")
                                                                                                .query(namespace)));
                                                        }
                                                        return b;
                                                }))
                                .aggregations("containers", a -> a
                                                .terms(t -> t
                                                                .field("container.id")
                                                                .size(10000))
                                                .aggregations("histogram", a2 -> a2
                                                                .dateHistogram(dh -> dh
                                                                                .field("@timestamp")
                                                                                .fixedInterval(t -> t
                                                                                                .time(intervalString))
                                                                                .timeZone(Common.TIME_ZONE)
                                                                                .extendedBounds(eb -> eb
                                                                                                .min(FieldDateMath.of(
                                                                                                                fdm -> fdm.value(
                                                                                                                                (double) start.toEpochMilli())))
                                                                                                .max(FieldDateMath.of(
                                                                                                                fdm -> fdm.value(
                                                                                                                                (double) end.toEpochMilli())))))
                                                                .aggregations("container_filter", a3 -> a3
                                                                                .filter(f -> f
                                                                                                .bool(b -> b
                                                                                                                .filter(f2 -> f2
                                                                                                                                .bool(b2 -> b2
                                                                                                                                                .should(s1 -> s1.term(
                                                                                                                                                                t -> t.field("data_stream.dataset")
                                                                                                                                                                                .value("kubernetes.container")))
                                                                                                                                                .minimumShouldMatch(
                                                                                                                                                                "1")))))
                                                                                .aggregations("cpu_metric", a4 -> a4
                                                                                                .topMetrics(tm -> tm
                                                                                                                .metrics(m -> m.field(
                                                                                                                                "kubernetes.container.cpu.usage.nanocores"))
                                                                                                                .size(1)
                                                                                                                .sort(sort -> sort
                                                                                                                                .field(f -> f.field(
                                                                                                                                                "@timestamp")
                                                                                                                                                .order(SortOrder.Desc)))))))),
                                Void.class);

                return processCoresUsedResponse(response, intervalString);
        }

        private Map<String, Long> processCoresUsedResponse(SearchResponse<Void> response, String interval) {
                Map<String, Long> aggregatedCores = new TreeMap<>();

                if (!response.aggregations().containsKey("containers")) {
                        return aggregatedCores;
                }

                StringTermsAggregate containersAgg = response.aggregations().get("containers").sterms();
                List<StringTermsBucket> containerBuckets = containersAgg.buckets().array();

                for (StringTermsBucket containerBucket : containerBuckets) {
                        if (!containerBucket.aggregations().containsKey("histogram"))
                                continue;

                        DateHistogramAggregate histogram = containerBucket.aggregations().get("histogram")
                                        .dateHistogram();
                        List<DateHistogramBucket> timeBuckets = histogram.buckets().array();

                        for (DateHistogramBucket timeBucket : timeBuckets) {
                                long epochMillis = timeBucket.key();
                                String timeBucketKey = Common.dateTimeFormatter.format(
                                                ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis),
                                                                ZoneId.of(Common.TIME_ZONE)));
                                String formattedTime = Common.formatTime(timeBucketKey, interval);

                                if (!timeBucket.aggregations().containsKey("container_filter"))
                                        continue;

                                var filterAgg = timeBucket.aggregations().get("container_filter").filter();

                                if (!filterAgg.aggregations().containsKey("cpu_metric"))
                                        continue;

                                TopMetricsAggregate topMetrics = filterAgg.aggregations().get("cpu_metric")
                                                .topMetrics();

                                if (!topMetrics.top().isEmpty()) {

                                        var metricValue = topMetrics.top().get(0).metrics()
                                                        .get("kubernetes.container.cpu.usage.nanocores");
                                        if (metricValue != null) {
                                                long nanos = 0;
                                                if (metricValue.isDouble()) {
                                                        nanos = (long) metricValue.doubleValue();
                                                } else if (metricValue.isLong()) {
                                                        nanos = metricValue.longValue();
                                                } else {
                                                        try {
                                                                nanos = Long.parseLong(metricValue._get().toString());
                                                        } catch (Exception e) {
                                                                logger.error("Error parsing nanos: " + e.getMessage(),
                                                                                e);
                                                        }
                                                }

                                                aggregatedCores.merge(formattedTime, nanos, Long::sum);
                                        }
                                }
                        }
                }

                return aggregatedCores;
        }

        private Map<String, Double> getTotalCoresUsage(Instant start, Instant end, String intervalString)
                        throws IOException {
                SearchResponse<Void> response = client.search(s -> s
                                .index("metrics-*")
                                .size(0)
                                .query(q -> q
                                                .bool(b -> b
                                                                .filter(f -> f
                                                                                .bool(b2 -> b2
                                                                                                .should(s1 -> s1.matchPhrase(
                                                                                                                mp -> mp.field("data_stream.dataset")
                                                                                                                                .query("kubernetes.container")))
                                                                                                .should(s2 -> s2.matchPhrase(
                                                                                                                mp -> mp.field("data_stream.dataset")
                                                                                                                                .query("kubernetes.state_node")))
                                                                                                .minimumShouldMatch(
                                                                                                                "1")))
                                                                .filter(f -> f
                                                                                .range(r -> r
                                                                                                .date(d -> d
                                                                                                                .field("@timestamp")
                                                                                                                .gte(start.toString())
                                                                                                                .lte(end.toString())
                                                                                                                .format("strict_date_optional_time"))))))
                                .aggregations("nodes", a -> a
                                                .terms(t -> t
                                                                .field("kubernetes.node.name.keyword")
                                                                .size(10000))
                                                .aggregations("histogram", a2 -> a2
                                                                .dateHistogram(dh -> dh
                                                                                .field("@timestamp")
                                                                                .fixedInterval(t -> t
                                                                                                .time(intervalString))
                                                                                .timeZone(Common.TIME_ZONE)
                                                                                .extendedBounds(eb -> eb
                                                                                                .min(FieldDateMath.of(
                                                                                                                fdm -> fdm.value(
                                                                                                                                (double) start.toEpochMilli())))
                                                                                                .max(FieldDateMath.of(
                                                                                                                 fdm -> fdm.value(
                                                                                                                                (double) end.toEpochMilli())))))
                                                                .aggregations("node_filter", a3 -> a3
                                                                                .filter(f -> f
                                                                                                .bool(b -> b
                                                                                                                .filter(f2 -> f2
                                                                                                                                .bool(b2 -> b2
                                                                                                                                                .should(s1 -> s1.term(
                                                                                                                                                                t -> t.field(
                                                                                                                                                                                "kubernetes.node.status.ready.keyword")
                                                                                                                                                                                .value("true")))
                                                                                                                                                .minimumShouldMatch(
                                                                                                                                                                "1")))
                                                                                                                .filter(f3 -> f3
                                                                                                                                .bool(b3 -> b3
                                                                                                                                                .should(s2 -> s2.term(
                                                                                                                                                                t -> t.field("data_stream.dataset")
                                                                                                                                                                                .value("kubernetes.state_node")))
                                                                                                                                                .minimumShouldMatch(
                                                                                                                                                                "1")))))
                                                                                .aggregations("total_cores_metric",
                                                                                                a4 -> a4
                                                                                                                .topMetrics(tm -> tm
                                                                                                                                .metrics(m -> m.field(
                                                                                                                                                "kubernetes.node.cpu.allocatable.cores"))
                                                                                                                                .size(1)
                                                                                                                                .sort(sort -> sort
                                                                                                                                                .field(f -> f.field(
                                                                                                                                                                "@timestamp")
                                                                                                                                                                .order(SortOrder.Desc)))))))),
                                Void.class);

                return processTotalCoresResponse(response, intervalString);
        }

        private Map<String, Double> processTotalCoresResponse(SearchResponse<Void> response, String interval) {
                Map<String, Double> aggregatedTotalCores = new TreeMap<>();

                if (!response.aggregations().containsKey("nodes")) {
                        return aggregatedTotalCores;
                }

                StringTermsAggregate nodesAgg = response.aggregations().get("nodes").sterms();
                List<StringTermsBucket> nodeBuckets = nodesAgg.buckets().array();

                for (StringTermsBucket nodeBucket : nodeBuckets) {
                        if (!nodeBucket.aggregations().containsKey("histogram"))
                                continue;

                        DateHistogramAggregate histogram = nodeBucket.aggregations().get("histogram").dateHistogram();
                        List<DateHistogramBucket> timeBuckets = histogram.buckets().array();

                        for (DateHistogramBucket timeBucket : timeBuckets) {
                                long epochMillis = timeBucket.key();
                                String timeBucketKey = Common.dateTimeFormatter.format(
                                                ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis),
                                                                ZoneId.of(Common.TIME_ZONE)));
                                String formattedTime = Common.formatTime(timeBucketKey, interval);

                                if (!timeBucket.aggregations().containsKey("node_filter"))
                                        continue;

                                var filterAgg = timeBucket.aggregations().get("node_filter").filter();

                                if (!filterAgg.aggregations().containsKey("total_cores_metric"))
                                        continue;

                                TopMetricsAggregate topMetrics = filterAgg.aggregations().get("total_cores_metric")
                                                .topMetrics();

                                if (!topMetrics.top().isEmpty()) {
                                        var metricValue = topMetrics.top().get(0).metrics()
                                                        .get("kubernetes.node.cpu.allocatable.cores");
                                        if (metricValue != null) {
                                                double cores = 0.0;
                                                if (metricValue.isDouble()) {
                                                        cores = metricValue.doubleValue();
                                                } else if (metricValue.isLong()) {
                                                        cores = (double) metricValue.longValue();
                                                } else {
                                                        try {
                                                                cores = Double.parseDouble(
                                                                                metricValue._get().toString());
                                                        } catch (Exception e) {
                                                                logger.error("Error parsing cores: " + e.getMessage(),
                                                                                e);
                                                        }
                                                }

                                                aggregatedTotalCores.merge(formattedTime, cores, Double::sum);
                                        }
                                }
                        }
                }
                return aggregatedTotalCores;
        }

        public List<Map<String, Object>> getRunningPodsPerNamespace(String hostName, String startTimeStr,
                        String endTimeStr,
                        String namespace) throws IOException {
                try {
                        Instant start = Common.parseInstant(startTimeStr);
                        Instant end = Common.parseInstant(endTimeStr);

                        SearchResponse<Void> response = client.search(s -> s
                                        .index("metrics-*")
                                        .size(0)
                                        .query(q -> q
                                                        .bool(b -> {
                                                                b.filter(buildHostFilter(hostName));
                                                                b.filter(buildDatasetFilter("kubernetes.state_pod"));
                                                                b.filter(f -> f
                                                                                .range(r -> r
                                                                                                .date(d -> d
                                                                                                                .field("@timestamp")
                                                                                                                .gte(start.toString())
                                                                                                                .lte(end.toString())
                                                                                                                .format("strict_date_optional_time"))));
                                                                if (namespace != null && !namespace.isEmpty()) {
                                                                        b.filter(f -> f.bool(nb -> nb
                                                                                        .should(s1 -> s1.term(t -> t.field("kubernetes.namespace.keyword").value(namespace)))
                                                                                        .should(s2 -> s2.term(t -> t.field("kubernetes.namespace").value(namespace)))
                                                                                        .minimumShouldMatch("1")));
                                                                }
                                                                return b;
                                                        }))
                                        .aggregations("namespaces", a -> a
                                                        .terms(t -> t
                                                                        .field("kubernetes.namespace.keyword")
                                                                        .size(5)
                                                                        .order(List.of(NamedValue.of("_count",
                                                                                        SortOrder.Desc))))
                                                        .aggregations("running_pods_filter", a2 -> a2
                                                                        .filter(f -> f
                                                                                        .bool(b -> b
                                                                                                        .filter(f2 -> f2
                                                                                                                        .bool(b2 -> b2
                                                                                                                                        .should(s1 -> s1.term(
                                                                                                                                                        t -> t.field("kubernetes.pod.status.phase.keyword")
                                                                                                                                                                        .value("running")))
                                                                                                                                        .minimumShouldMatch(
                                                                                                                                                        "1")))))
                                                                        .aggregations("pod_cardinality", a3 -> a3
                                                                                        .cardinality(c -> c
                                                                                                        .field("kubernetes.pod.name.keyword"))))),
                                        Void.class);

                        return processRunningPodsResponse(response);

                } catch (Exception e) {
                        throw new IOException("Error fetching running pods per namespace: " + e.getMessage(), e);
                }
        }

        private List<Map<String, Object>> processRunningPodsResponse(SearchResponse<Void> response) {
                List<Map<String, Object>> result = new ArrayList<>();

                if (!response.aggregations().containsKey("namespaces")) {
                        return result;
                }

                StringTermsAggregate namespacesAgg = response.aggregations().get("namespaces").sterms();
                List<StringTermsBucket> buckets = namespacesAgg.buckets().array();

                for (StringTermsBucket bucket : buckets) {
                        String namespace = bucket.key().stringValue();
                        long runningPodsCount = 0;

                        if (bucket.aggregations().containsKey("running_pods_filter")) {
                                var filterAgg = bucket.aggregations().get("running_pods_filter").filter();
                                if (filterAgg.aggregations().containsKey("pod_cardinality")) {
                                        runningPodsCount = filterAgg.aggregations().get("pod_cardinality").cardinality()
                                                        .value();
                                }
                        }

                        Map<String, Object> dataPoint = new HashMap<>();
                        dataPoint.put("namespace", namespace);
                        dataPoint.put("running_pods_count", runningPodsCount);
                        result.add(dataPoint);
                }

                return result;
        }

        public Map<String, Long> getPodStatusCounts(String hostName, String startTimeStr, String endTimeStr,
                        String namespace)
                        throws IOException {
                try {
                        Instant end = Common.parseInstant(endTimeStr);
                        Instant start = Common.parseInstant(startTimeStr);

                        SearchResponse<Void> response = client.search(s -> s
                                        .index("metrics-*")
                                        .size(0)
                                        .query(q -> q
                                                        .bool(b -> {
                                                                b.filter(buildHostFilter(hostName));
                                                                b.filter(buildDatasetFilter("kubernetes.state_pod"));
                                                                b.filter(f -> f
                                                                                .range(r -> r
                                                                                                .date(d -> d
                                                                                                                .field("@timestamp")
                                                                                                                .gte(start.toString())
                                                                                                                .lte(end.toString())
                                                                                                                .format("strict_date_optional_time"))));
                                                                if (namespace != null && !namespace.isEmpty()) {
                                                                        b.filter(f -> f.bool(nb -> nb
                                                                                        .should(s1 -> s1.term(t -> t.field("kubernetes.namespace.keyword").value(namespace)))
                                                                                        .should(s2 -> s2.term(t -> t.field("kubernetes.namespace").value(namespace)))
                                                                                        .minimumShouldMatch("1")));
                                                                }
                                                                return b;
                                                        }))
                                        .aggregations("status_counts", a -> a
                                                        .terms(t -> t
                                                                        .field("kubernetes.pod.status.phase.keyword")
                                                                        .size(20))
                                                        .aggregations("unique_pods", a2 -> a2
                                                                        .cardinality(c -> c
                                                                                        .field("kubernetes.pod.name.keyword")))),
                                        Void.class);

                        return processPodStatusResponse(response);

                } catch (Exception e) {
                        logger.error("Error fetching pod status counts: {}", e.getMessage(), e);
                        throw new IOException("Error fetching pod status counts: " + e.getMessage(), e);
                }
        }

        private Map<String, Long> processPodStatusResponse(SearchResponse<Void> response) {
                Map<String, Long> counts = new HashMap<>();
                // counts.put("Running", 0L);
                // counts.put("Succeeded", 0L);
                // counts.put("Pending", 0L);
                // counts.put("Failed", 0L);

                if (!response.aggregations().containsKey("status_counts")) {
                        return counts;
                }

                StringTermsAggregate statusAgg = response.aggregations().get("status_counts").sterms();
                List<StringTermsBucket> buckets = statusAgg.buckets().array();

                for (StringTermsBucket bucket : buckets) {
                        String status = bucket.key().stringValue();
                        long count = 0;

                        if (bucket.aggregations().containsKey("unique_pods")) {
                                count = bucket.aggregations().get("unique_pods").cardinality().value();
                        }

                        String normalizedKey = normalizeStatus(status);
                        counts.put(normalizedKey, count);
                }

                return counts;
        }

        private String normalizeStatus(String status) {
                if (status == null)
                        return "Unknown";
                String lower = status.toLowerCase();
                if (lower.equals("running"))
                        return "Running";
                if (lower.equals("pending"))
                        return "Pending";
                if (lower.equals("succeeded"))
                        return "Succeeded";
                if (lower.equals("failed"))
                        return "Failed";
                return status; // Fallback
        }

        public Map<String, Double> getDeploymentStatusCounts(String hostName, String startTimeStr, String endTimeStr,
                        String namespace)
                        throws IOException {
                try {
                        Instant end = Common.parseInstant(endTimeStr);
                        Instant start = Common.parseInstant(startTimeStr);
                        final Instant innerStart = end.minus(Duration.ofMinutes(5)).isBefore(start) ? start
                                        : end.minus(Duration.ofMinutes(5));

                        SearchResponse<Void> response = client.search(s -> s
                                        .index("metrics-*")
                                        .size(0)
                                        .runtimeMappings("ready", rt -> rt
                                                        .type(RuntimeFieldType.Long)
                                                        .script(sc -> sc
                                                                        .source("if (doc.containsKey('kubernetes.deployment.replicas.desired') && doc.containsKey('kubernetes.deployment.replicas.available') && !doc['kubernetes.deployment.replicas.desired'].empty && !doc['kubernetes.deployment.replicas.available'].empty && (doc['kubernetes.deployment.replicas.desired'].value - doc['kubernetes.deployment.replicas.available'].value == 0)) { emit(1); }")))
                                        .runtimeMappings("not_ready", rt -> rt
                                                        .type(RuntimeFieldType.Long)
                                                        .script(sc -> sc
                                                                        .source("if (doc.containsKey('kubernetes.deployment.replicas.desired') && doc.containsKey('kubernetes.deployment.replicas.available') && !doc['kubernetes.deployment.replicas.desired'].empty && !doc['kubernetes.deployment.replicas.available'].empty && (doc['kubernetes.deployment.replicas.desired'].value - doc['kubernetes.deployment.replicas.available'].value != 0)) { emit(1); }")))
                                        .query(q -> q
                                                        .bool(b -> {
                                                                b.filter(buildHostFilter(hostName));
                                                                b.filter(buildDatasetFilter("kubernetes.state_deployment"));
                                                                b.filter(f -> f
                                                                                .range(r -> r
                                                                                                .date(d -> d
                                                                                                                .field("@timestamp")
                                                                                                                .gte(start.toString())
                                                                                                                .lte(end.toString())
                                                                                                                .format("strict_date_optional_time")
                                                                                                                .timeZone(Common.TIME_ZONE))));
                                                                if (namespace != null && !namespace.isEmpty()) {
                                                                        b.filter(f -> f.bool(nb -> nb
                                                                                        .should(s1 -> s1.term(t -> t.field("kubernetes.namespace.keyword").value(namespace)))
                                                                                        .should(s2 -> s2.term(t -> t.field("kubernetes.namespace").value(namespace)))
                                                                                        .minimumShouldMatch("1")));
                                                                }
                                                                return b;
                                                        }))
                                        .aggregations("deployments", a -> a
                                                        .terms(t -> t
                                                                        .field("kubernetes.deployment.name.keyword")
                                                                        .size(10000))
                                                        .aggregations("ready_wrapper", a2 -> a2
                                                                        .filter(f -> f
                                                                                        .bool(b -> b
                                                                                                        .filter(f2 -> f2
                                                                                                                        .range(r -> r
                                                                                                                                        .date(d -> d
                                                                                                                                                        .field("@timestamp")
                                                                                                                                                        .gte(innerStart.toString())
                                                                                                                                                        .lte(end.toString())
                                                                                                                                                        .format("strict_date_optional_time"))))
                                                                                                        .filter(f2 -> f2
                                                                                                                        .exists(e -> e.field(
                                                                                                                                        "ready")))))
                                                                        .aggregations("ready_metric", sub -> sub
                                                                                        .topMetrics(tm -> tm
                                                                                                        .metrics(m -> m.field(
                                                                                                                        "ready"))
                                                                                                        .size(1)
                                                                                                        .sort(st -> st
                                                                                                                        .field(fd -> fd
                                                                                                                                        .field("@timestamp")
                                                                                                                                        .order(SortOrder.Desc))))))
                                                        .aggregations("not_ready_wrapper", a2 -> a2
                                                                        .filter(f -> f
                                                                                        .bool(b -> b
                                                                                                        .filter(f2 -> f2
                                                                                                                        .range(r -> r
                                                                                                                                        .date(d -> d
                                                                                                                                                        .field("@timestamp")
                                                                                                                                                        .gte(innerStart.toString())
                                                                                                                                                        .lte(end.toString())
                                                                                                                                                        .format("strict_date_optional_time"))))
                                                                                                        .filter(f2 -> f2
                                                                                                                        .exists(e -> e.field(
                                                                                                                                        "not_ready")))))
                                                                        .aggregations("not_ready_metric", sub -> sub
                                                                                        .topMetrics(tm -> tm
                                                                                                        .metrics(m -> m.field(
                                                                                                                        "not_ready"))
                                                                                                        .size(1)
                                                                                                        .sort(st -> st
                                                                                                                        .field(fd -> fd
                                                                                                                                        .field("@timestamp")
                                                                                                                                        .order(SortOrder.Desc))))))),
                                        Void.class);

                        // System.out.println("SearchResponse: " + response);
                        return processDeploymentStatusResponse(response);

                } catch (Exception e) {
                        throw new IOException("Error fetching deployment status counts: " + e.getMessage(), e);
                }
        }

        private Map<String, Double> processDeploymentStatusResponse(SearchResponse<Void> response) {
                Map<String, Double> counts = new HashMap<>();
                double totalReady = 0;
                double totalNotReady = 0;

                if (!response.aggregations().containsKey("deployments")) {
                        counts.put("Ready", 0.0);
                        counts.put("NotReady", 0.0);
                        return counts;
                }

                StringTermsAggregate deploymentsAgg = response.aggregations().get("deployments").sterms();
                List<StringTermsBucket> buckets = deploymentsAgg.buckets().array();

                for (StringTermsBucket bucket : buckets) {
                        if (bucket.aggregations().containsKey("ready_wrapper")) {
                                var wrapper = bucket.aggregations().get("ready_wrapper");
                                if (wrapper.isFilter()) {
                                        totalReady += getMetricValue(wrapper.filter().aggregations(), "ready_metric",
                                                        "ready");
                                }
                        }

                        if (bucket.aggregations().containsKey("not_ready_wrapper")) {
                                var wrapper = bucket.aggregations().get("not_ready_wrapper");
                                if (wrapper.isFilter()) {
                                        totalNotReady += getMetricValue(wrapper.filter().aggregations(),
                                                        "not_ready_metric", "not_ready");
                                }
                        }
                }

                counts.put("Ready", totalReady);
                counts.put("NotReady", totalNotReady);
                return counts;
        }

        public Map<String, Double> getDaemonSetStatusCounts(String hostName, String startTimeStr, String endTimeStr,
                        String namespace)
                        throws IOException {
                try {
                        Instant end = Common.parseInstant(endTimeStr);
                        Instant start = Common.parseInstant(startTimeStr);
                        final Instant innerStart = end.minus(Duration.ofMinutes(5)).isBefore(start) ? start
                                        : end.minus(Duration.ofMinutes(5));

                        SearchResponse<Void> response = client.search(s -> s
                                        .index("metrics-*")
                                        .size(0)
                                        .runtimeMappings("ready", rt -> rt
                                                        .type(RuntimeFieldType.Long)
                                                        .script(sc -> sc
                                                                        .source("if (doc.containsKey('kubernetes.daemonset.replicas.desired') && doc.containsKey('kubernetes.daemonset.replicas.ready') && !doc['kubernetes.daemonset.replicas.desired'].empty && !doc['kubernetes.daemonset.replicas.ready'].empty && (doc['kubernetes.daemonset.replicas.desired'].value - doc['kubernetes.daemonset.replicas.ready'].value == 0)) { emit(1); }")))
                                        .runtimeMappings("not_ready", rt -> rt
                                                        .type(RuntimeFieldType.Long)
                                                        .script(sc -> sc
                                                                        .source("if (doc.containsKey('kubernetes.daemonset.replicas.desired') && doc.containsKey('kubernetes.daemonset.replicas.ready') && !doc['kubernetes.daemonset.replicas.desired'].empty && !doc['kubernetes.daemonset.replicas.ready'].empty && (doc['kubernetes.daemonset.replicas.desired'].value - doc['kubernetes.daemonset.replicas.ready'].value != 0)) { emit(1); }")))
                                        .query(q -> q
                                                        .bool(b -> {
                                                                b.filter(buildHostFilter(hostName));
                                                                b.filter(buildDatasetFilter("kubernetes.state_daemonset"));
                                                                b.filter(f -> f
                                                                                .range(r -> r
                                                                                                .date(d -> d
                                                                                                                .field("@timestamp")
                                                                                                                .gte(start.toString())
                                                                                                                .lte(end.toString())
                                                                                                                .format("strict_date_optional_time")
                                                                                                                .timeZone(Common.TIME_ZONE))));
                                                                if (namespace != null && !namespace.isEmpty()) {
                                                                        b.filter(f -> f.bool(nb -> nb
                                                                                        .should(s1 -> s1.term(t -> t.field("kubernetes.namespace.keyword").value(namespace)))
                                                                                        .should(s2 -> s2.term(t -> t.field("kubernetes.namespace").value(namespace)))
                                                                                        .minimumShouldMatch("1")));
                                                                }
                                                                return b;
                                                        }))
                                        .aggregations("daemonsets", a -> a
                                                        .terms(t -> t
                                                                        .field("kubernetes.daemonset.name.keyword")
                                                                        .size(10000))
                                                        .aggregations("ready_wrapper", a2 -> a2
                                                                        .filter(f -> f
                                                                                        .bool(b -> b
                                                                                                        .filter(f2 -> f2
                                                                                                                        .range(r -> r
                                                                                                                                        .date(d -> d
                                                                                                                                                        .field("@timestamp")
                                                                                                                                                        .gte(innerStart.toString())
                                                                                                                                                        .lte(end.toString())
                                                                                                                                                        .format("strict_date_optional_time"))))
                                                                                                        .filter(f2 -> f2
                                                                                                                        .exists(e -> e.field(
                                                                                                                                        "ready")))))
                                                                        .aggregations("ready_metric", sub -> sub
                                                                                        .topMetrics(tm -> tm
                                                                                                        .metrics(m -> m.field(
                                                                                                                        "ready"))
                                                                                                        .size(1)
                                                                                                        .sort(st -> st
                                                                                                                        .field(fd -> fd
                                                                                                                                        .field("@timestamp")
                                                                                                                                        .order(SortOrder.Desc))))))
                                                        .aggregations("not_ready_wrapper", a2 -> a2
                                                                        .filter(f -> f
                                                                                        .bool(b -> b
                                                                                                        .filter(f2 -> f2
                                                                                                                        .range(r -> r
                                                                                                                                        .date(d -> d
                                                                                                                                                        .field("@timestamp")
                                                                                                                                                        .gte(innerStart.toString())
                                                                                                                                                        .lte(end.toString())
                                                                                                                                                        .format("strict_date_optional_time"))))
                                                                                                        .filter(f2 -> f2
                                                                                                                        .exists(e -> e.field(
                                                                                                                                        "not_ready")))))
                                                                        .aggregations("not_ready_metric", sub -> sub
                                                                                        .topMetrics(tm -> tm
                                                                                                        .metrics(m -> m.field(
                                                                                                                        "not_ready"))
                                                                                                        .size(1)
                                                                                                        .sort(st -> st
                                                                                                                        .field(fd -> fd
                                                                                                                                        .field("@timestamp")
                                                                                                                                        .order(SortOrder.Desc))))))),
                                        Void.class);

                        return processDaemonSetStatusResponse(response);

                } catch (Exception e) {
                        throw new IOException("Error fetching daemonset status counts: " + e.getMessage(), e);
                }
        }

        private Map<String, Double> processDaemonSetStatusResponse(SearchResponse<Void> response) {
                Map<String, Double> counts = new HashMap<>();
                double totalReady = 0;
                double totalNotReady = 0;

                if (!response.aggregations().containsKey("daemonsets")) {
                        counts.put("Ready", 0.0);
                        counts.put("NotReady", 0.0);
                        return counts;
                }

                StringTermsAggregate daemonsetsAgg = response.aggregations().get("daemonsets").sterms();
                List<StringTermsBucket> buckets = daemonsetsAgg.buckets().array();

                for (StringTermsBucket bucket : buckets) {
                        if (bucket.aggregations().containsKey("ready_wrapper")) {
                                var wrapper = bucket.aggregations().get("ready_wrapper");
                                if (wrapper.isFilter()) {
                                        totalReady += getMetricValue(wrapper.filter().aggregations(), "ready_metric",
                                                        "ready");
                                }
                        }

                        if (bucket.aggregations().containsKey("not_ready_wrapper")) {
                                var wrapper = bucket.aggregations().get("not_ready_wrapper");
                                if (wrapper.isFilter()) {
                                        totalNotReady += getMetricValue(wrapper.filter().aggregations(),
                                                        "not_ready_metric", "not_ready");
                                }
                        }
                }

                counts.put("Ready", totalReady);
                counts.put("NotReady", totalNotReady);
                return counts;
        }

        public Map<String, Double> getReplicaSetStatusCounts(String hostName, String startTimeStr, String endTimeStr,
                        String namespace)
                        throws IOException {
                try {
                        Instant end = Common.parseInstant(endTimeStr);
                        Instant start = Common.parseInstant(startTimeStr);
                        final Instant innerStart = end.minus(Duration.ofMinutes(5)).isBefore(start) ? start
                                        : end.minus(Duration.ofMinutes(5));

                        SearchResponse<Void> response = client.search(s -> s
                                        .index("metrics-*")
                                        .size(0)
                                        .runtimeMappings("not_ready", rt -> rt
                                                        .type(RuntimeFieldType.Long)
                                                        .script(sc -> sc
                                                                        .source("def ready = (doc.containsKey('kubernetes.replicaset.replicas.ready') && !doc['kubernetes.replicaset.replicas.ready'].empty) ? doc['kubernetes.replicaset.replicas.ready'].value : 0; def des = (doc.containsKey('kubernetes.replicaset.replicas.desired') && !doc['kubernetes.replicaset.replicas.desired'].empty) ? doc['kubernetes.replicaset.replicas.desired'].value : 0; emit(des - ready);")))
                                        .query(q -> q
                                                        .bool(b -> {
                                                                b.filter(buildHostFilter(hostName));
                                                                b.filter(buildDatasetFilter("kubernetes.state_replicaset"));
                                                                b.filter(f -> f
                                                                                .range(r -> r
                                                                                                .date(d -> d
                                                                                                                .field("@timestamp")
                                                                                                                .gte(start.toString())
                                                                                                                .lte(end.toString())
                                                                                                                .format("strict_date_optional_time")
                                                                                                                .timeZone(Common.TIME_ZONE))));
                                                                if (namespace != null && !namespace.isEmpty()) {
                                                                        b.filter(f -> f.bool(nb -> nb
                                                                                        .should(s1 -> s1.term(t -> t.field("kubernetes.namespace.keyword").value(namespace)))
                                                                                        .should(s2 -> s2.term(t -> t.field("kubernetes.namespace").value(namespace)))
                                                                                        .minimumShouldMatch("1")));
                                                                }
                                                                return b;
                                                        }))
                                        .aggregations("replicasets", a -> a
                                                        .terms(t -> t
                                                                        .field("kubernetes.replicaset.name.keyword")
                                                                        .size(10000))
                                                        .aggregations("ready_wrapper", a2 -> a2
                                                                        .filter(f -> f
                                                                                        .bool(b -> b
                                                                                                        .filter(f2 -> f2
                                                                                                                        .range(r -> r
                                                                                                                                        .date(d -> d
                                                                                                                                                        .field("@timestamp")
                                                                                                                                                        .gte(innerStart.toString())
                                                                                                                                                        .lte(end.toString())
                                                                                                                                                        .format("strict_date_optional_time"))))
                                                                                                        .filter(f2 -> f2
                                                                                                                        .exists(e -> e.field(
                                                                                                                                        "kubernetes.replicaset.replicas.ready")))))
                                                                        .aggregations("ready_metric", sub -> sub
                                                                                        .topMetrics(tm -> tm
                                                                                                        .metrics(m -> m.field(
                                                                                                                        "kubernetes.replicaset.replicas.ready"))
                                                                                                        .size(1)
                                                                                                        .sort(st -> st
                                                                                                                        .field(fd -> fd
                                                                                                                                        .field("@timestamp")
                                                                                                                                        .order(SortOrder.Desc))))))
                                                        .aggregations("not_ready_wrapper", a2 -> a2
                                                                        .filter(f -> f
                                                                                        .bool(b -> b
                                                                                                        .filter(f2 -> f2
                                                                                                                        .range(r -> r
                                                                                                                                        .date(d -> d
                                                                                                                                                        .field("@timestamp")
                                                                                                                                                        .gte(innerStart.toString())
                                                                                                                                                        .lte(end.toString())
                                                                                                                                                        .format("strict_date_optional_time"))))
                                                                                                        .filter(f2 -> f2
                                                                                                                        .exists(e -> e.field(
                                                                                                                                        "not_ready")))))
                                                                        .aggregations("not_ready_metric", sub -> sub
                                                                                        .topMetrics(tm -> tm
                                                                                                        .metrics(m -> m.field(
                                                                                                                        "not_ready"))
                                                                                                        .size(1)
                                                                                                        .sort(st -> st
                                                                                                                        .field(fd -> fd
                                                                                                                                        .field("@timestamp")
                                                                                                                                        .order(SortOrder.Desc))))))),
                                        Void.class);

                        return processReplicaSetStatusResponse(response);

                } catch (Exception e) {
                        throw new IOException("Error fetching replicaset status counts: " + e.getMessage(), e);
                }
        }

        private Map<String, Double> processReplicaSetStatusResponse(SearchResponse<Void> response) {
                Map<String, Double> counts = new HashMap<>();
                double totalReady = 0;
                double totalNotReady = 0;

                if (!response.aggregations().containsKey("replicasets")) {
                        counts.put("Ready", 0.0);
                        counts.put("NotReady", 0.0);
                        return counts;
                }

                StringTermsAggregate replicasetsAgg = response.aggregations().get("replicasets").sterms();
                List<StringTermsBucket> buckets = replicasetsAgg.buckets().array();

                for (StringTermsBucket bucket : buckets) {
                        double notReadyDiff = 0;
                        boolean hasNotReadyMetric = false;

                        if (bucket.aggregations().containsKey("not_ready_wrapper")) {
                                var wrapper = bucket.aggregations().get("not_ready_wrapper");
                                if (wrapper.isFilter()) {
                                        if (wrapper.filter().aggregations().containsKey("not_ready_metric")) {
                                                var topMetrics = wrapper.filter().aggregations().get("not_ready_metric")
                                                                .topMetrics();
                                                if (!topMetrics.top().isEmpty()) {
                                                        var val = topMetrics.top().get(0).metrics().get("not_ready");
                                                        if (val != null && !val.isNull()) {
                                                                hasNotReadyMetric = true;
                                                                if (val.isDouble())
                                                                        notReadyDiff = val.doubleValue();
                                                                else if (val.isLong())
                                                                        notReadyDiff = (double) val.longValue();
                                                                else
                                                                        try {
                                                                                notReadyDiff = Double.parseDouble(
                                                                                                val._get().toString());
                                                                        } catch (Exception e) {
                                                                        }
                                                        }
                                                }
                                        }
                                }
                        }

                        if (hasNotReadyMetric) {
                                if (notReadyDiff == 0) {
                                        totalReady++;
                                } else {
                                        totalNotReady++;
                                }
                        } else {
                                if (bucket.docCount() > 0) {
                                        totalReady++;
                                }
                        }
                }

                counts.put("Ready", totalReady);
                counts.put("NotReady", totalNotReady);
                return counts;
        }

        public Map<String, Double> getTopCpuIntensivePods(String hostName, String startTimeStr, String endTimeStr,
                        String namespace) throws IOException {
                return getTopMetricPods(hostName, namespace, startTimeStr, endTimeStr,
                                "kubernetes.pod.cpu.usage.node.pct");
        }

        public Map<String, Double> getTopMemoryIntensivePods(String hostName, String startTimeStr, String endTimeStr,
                        String namespace) throws IOException {
                return getTopMetricPods(hostName, namespace, startTimeStr, endTimeStr,
                                "kubernetes.pod.memory.usage.node.pct");
        }

        public Map<String, Double> getTopCpuIntensivePodsPerLimit(String hostName, String startTimeStr,
                        String endTimeStr,
                        String namespace)
                        throws IOException {
                return getTopMetricPods(hostName, namespace, startTimeStr, endTimeStr,
                                "kubernetes.pod.cpu.usage.limit.pct");
        }

        public Map<String, Double> getTopMemoryIntensivePodsPerLimit(String hostName, String startTimeStr,
                        String endTimeStr, String namespace)
                        throws IOException {
                return getTopMetricPods(hostName, namespace, startTimeStr, endTimeStr,
                                "kubernetes.pod.memory.usage.limit.pct");
        }

        private Map<String, Double> getTopMetricPods(String hostName, String namespace, String startTimeStr,
                        String endTimeStr, String metricField)
                        throws IOException {
                try {
                        Instant end = Common.parseInstant(endTimeStr);
                        Instant start = Common.parseInstant(startTimeStr);

                        SearchResponse<Void> response = client.search(s -> s
                                        .index("metrics-*")
                                        .size(0)
                                        .query(q -> q
                                                        .bool(b -> {
                                                                b.filter(f -> f
                                                                                .exists(e -> e.field(metricField)));
                                                                b.filter(buildHostFilter(hostName));
                                                                b.filter(buildDatasetFilter("kubernetes.pod"));
                                                                b.filter(f -> f
                                                                                .range(r -> r
                                                                                                .date(d -> d
                                                                                                                .field("@timestamp")
                                                                                                                .gte(start.toString())
                                                                                                                .lte(end.toString())
                                                                                                                .format("strict_date_optional_time")
                                                                                                                .timeZone(Common.TIME_ZONE))));
                                                                if (namespace != null && !namespace.isEmpty()) {
                                                                        b.filter(f -> f.bool(nb -> nb
                                                                                        .should(s1 -> s1.term(t -> t.field("kubernetes.namespace.keyword").value(namespace)))
                                                                                        .should(s2 -> s2.term(t -> t.field("kubernetes.namespace").value(namespace)))
                                                                                        .minimumShouldMatch("1")));
                                                                }
                                                                return b;
                                                        }))
                                        .aggregations("top_pods", a -> a
                                                        .terms(t -> t
                                                                        .field("kubernetes.pod.name.keyword")
                                                                        .size(50))
                                                        .aggregations("usage_metric", sub -> sub
                                                                        .topMetrics(tm -> tm
                                                                                        .metrics(m -> m.field(
                                                                                                        metricField))
                                                                                        .size(1)
                                                                                        .sort(st -> st
                                                                                                        .field(fd -> fd
                                                                                                                        .field("@timestamp")
                                                                                                                        .order(SortOrder.Desc)))))),
                                        Void.class);

                        return processTopMetricPodsResponse(response, metricField);

                } catch (Exception e) {
                        throw new IOException(
                                        "Error fetching top pods for metric " + metricField + ": " + e.getMessage(), e);
                }
        }

        private Map<String, Double> processTopMetricPodsResponse(SearchResponse<Void> response, String metricField) {
                Map<String, Double> podMetricUsage = new HashMap<>();

                if (!response.aggregations().containsKey("top_pods")) {
                        return podMetricUsage;
                }

                StringTermsAggregate topPodsAgg = response.aggregations().get("top_pods").sterms();
                List<StringTermsBucket> buckets = topPodsAgg.buckets().array();

                for (StringTermsBucket bucket : buckets) {
                        String podName = bucket.key().stringValue();
                        double usage = 0.0;

                        if (bucket.aggregations().containsKey("usage_metric")) {
                                usage = getMetricValue(bucket.aggregations(), "usage_metric", metricField);
                        } else if (bucket.aggregations().containsKey("usage_wrapper")) {
                                var wrapper = bucket.aggregations().get("usage_wrapper");
                                if (wrapper.isFilter()) {
                                        usage = getMetricValue(wrapper.filter().aggregations(), "usage_metric",
                                                        metricField);
                                }
                        }

                        podMetricUsage.put(podName, usage * 100);
                }

                podMetricUsage = podMetricUsage.entrySet().stream()
                                .sorted(Map.Entry.comparingByValue(Comparator.reverseOrder()))
                                .limit(5)
                                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue, (e1, e2) -> e1,
                                                LinkedHashMap::new));

                return podMetricUsage;
        }

        public Map<String, Long> getNodeStatusCounts(String hostName, String startTimeStr, String endTimeStr)
                        throws IOException {
                try {
                        Instant end = Common.parseInstant(endTimeStr);
                        Instant start = Common.parseInstant(startTimeStr);
                        final Instant innerStart = end.minus(Duration.ofMinutes(5)).isBefore(start) ? start
                                        : end.minus(Duration.ofMinutes(5));

                        SearchResponse<Void> response = client.search(s -> s
                                        .index("metrics-*")
                                        .size(0)
                                        .runtimeMappings("ready", rm -> rm
                                                        .type(RuntimeFieldType.Long)
                                                        .script(sc -> sc
                                                                        .source("if (doc.containsKey('kubernetes.node.status.ready.keyword') && !doc['kubernetes.node.status.ready.keyword'].empty && doc['kubernetes.node.status.ready.keyword'].value == 'true') { emit(1); }")))
                                        .runtimeMappings("not_ready", rm -> rm
                                                        .type(RuntimeFieldType.Long)
                                                        .script(sc -> sc
                                                                        .source("if (doc.containsKey('kubernetes.node.status.ready.keyword') && !doc['kubernetes.node.status.ready.keyword'].empty && (doc['kubernetes.node.status.ready.keyword'].value == 'false' || doc['kubernetes.node.status.ready.keyword'].value == 'unknown')) { emit(1); }")))
                                        .query(q -> q
                                                        .bool(b -> b
                                                                        .filter(buildHostFilter(hostName))
                                                                        .filter(buildDatasetFilter("kubernetes.state_node"))
                                                                        .filter(f -> f
                                                                                        .range(r -> r
                                                                                                        .date(d -> d
                                                                                                                        .field("@timestamp")
                                                                                                                        .gte(start.toString())
                                                                                                                        .lte(end.toString())
                                                                                                                        .format("strict_date_optional_time")
                                                                                                                        .timeZone(Common.TIME_ZONE))))))
                                        .aggregations("nodes", a -> a
                                                        .terms(t -> t
                                                                        .field("kubernetes.node.name.keyword")
                                                                        .size(10000))
                                                        .aggregations("time_window", a2 -> a2
                                                                        .filter(f -> f
                                                                                        .range(r -> r
                                                                                                        .date(d -> d
                                                                                                                        .field("@timestamp")
                                                                                                                        .gte(innerStart.toString())
                                                                                                                        .lte(end.toString())
                                                                                                                        .format("strict_date_optional_time"))))
                                                                        .aggregations("ready_wrapper", a3 -> a3
                                                                                        .filter(f -> f
                                                                                                        .exists(e -> e.field(
                                                                                                                        "ready")))
                                                                                        .aggregations("ready_metric",
                                                                                                        sub -> sub
                                                                                                                        .topMetrics(tm -> tm
                                                                                                                                        .metrics(m -> m.field(
                                                                                                                                                        "ready"))
                                                                                                                                        .size(1)
                                                                                                                                        .sort(st -> st.field(
                                                                                                                                                        fd -> fd.field("@timestamp")
                                                                                                                                                                        .order(SortOrder.Desc))))))
                                                                        .aggregations("not_ready_wrapper", a3 -> a3
                                                                                        .filter(f -> f
                                                                                                        .exists(e -> e.field(
                                                                                                                        "not_ready")))
                                                                                        .aggregations("not_ready_metric",
                                                                                                        sub -> sub
                                                                                                                        .topMetrics(tm -> tm
                                                                                                                                        .metrics(m -> m.field(
                                                                                                                                                        "not_ready"))
                                                                                                                                        .size(1)
                                                                                                                                        .sort(st -> st.field(
                                                                                                                                                        fd -> fd.field("@timestamp")
                                                                                                                                                                        .order(SortOrder.Desc)))))))),
                                        Void.class);

                        return processNodeStatusResponse(response);

                } catch (Exception e) {
                        throw new IOException("Error fetching node status counts: " + e.getMessage(), e);
                }
        }

        private Map<String, Long> processNodeStatusResponse(SearchResponse<Void> response) {
                Map<String, Long> counts = new HashMap<>();
                long totalReady = 0;
                long totalNotReady = 0;

                if (!response.aggregations().containsKey("nodes")) {
                        counts.put("Ready", 0L);
                        counts.put("NotReady", 0L);
                        return counts;
                }

                StringTermsAggregate nodesAgg = response.aggregations().get("nodes").sterms();
                List<StringTermsBucket> buckets = nodesAgg.buckets().array();

                for (StringTermsBucket bucket : buckets) {
                        if (bucket.aggregations().containsKey("time_window")) {
                                var timeWindow = bucket.aggregations().get("time_window").filter();

                                boolean isReady = false;
                                if (timeWindow.aggregations().containsKey("ready_wrapper")) {
                                        var wrapper = timeWindow.aggregations().get("ready_wrapper");
                                        if (wrapper.isFilter() && wrapper.filter().docCount() > 0) {
                                                isReady = true;
                                        }
                                }

                                if (isReady) {
                                        totalReady++;
                                } else {
                                        boolean isNotReady = false;
                                        if (timeWindow.aggregations().containsKey("not_ready_wrapper")) {
                                                var wrapper = timeWindow.aggregations().get("not_ready_wrapper");
                                                if (wrapper.isFilter() && wrapper.filter().docCount() > 0) {
                                                        isNotReady = true;
                                                }
                                        }

                                        if (isNotReady) {
                                                totalNotReady++;
                                        } else if (bucket.docCount() > 0) {
                                                totalReady++;
                                        }
                                }
                        } else if (bucket.docCount() > 0) {
                                totalReady++;
                        }
                }

                counts.put("Ready", totalReady);
                counts.put("NotReady", totalNotReady);
                return counts;
        }

        private double getMetricValue(Map<String, co.elastic.clients.elasticsearch._types.aggregations.Aggregate> aggs,
                        String aggName, String fieldName) {
                if (!aggs.containsKey(aggName))
                        return 0.0;
                var topMetrics = aggs.get(aggName).topMetrics();
                if (topMetrics.top().isEmpty())
                        return 0.0;

                var val = topMetrics.top().get(0).metrics().get(fieldName);
                if (val == null || val.isNull()) {
                        return 0.0;
                }
                if (val.isDouble()) {
                        return val.doubleValue();
                }
                if (val.isLong()) {
                        return (double) val.longValue();
                }
                try {
                        return Double.parseDouble(val._get().toString());
                } catch (Exception e) {
                        return 0.0;
                }
        }

        public Map<String, Object> getClusterNodeOverview(String hostName, String startTimeStr, String endTimeStr)
                        throws IOException {
                try {
                        List<Map<String, Object>> nodeDataList = new ArrayList<>();

                        // 2. Get Cluster Totals (Reuse existing methods)
                        Map<String, Long> nodeStatus = getNodeStatusCounts(hostName, startTimeStr, endTimeStr);
                        long totalNodes = nodeStatus.values().stream().mapToLong(Long::longValue).sum();

                        Map<String, Long> podStatus = getPodStatusCounts(hostName, startTimeStr, endTimeStr, null);
                        long totalPods = podStatus.values().stream().mapToLong(Long::longValue).sum();

                        Map<String, Double> deployStatus = getDeploymentStatusCounts(hostName, startTimeStr, endTimeStr,
                                        null);
                        long totalDeployments = (long) (deployStatus.getOrDefault("Ready", 0.0)
                                        + deployStatus.getOrDefault("NotReady", 0.0));

                        Map<String, Double> dsStatus = getDaemonSetStatusCounts(hostName, startTimeStr, endTimeStr,
                                        null);
                        long totalDaemonSets = (long) (dsStatus.getOrDefault("Ready", 0.0)
                                        + dsStatus.getOrDefault("NotReady", 0.0));

                        Map<String, Double> rsStatus = getReplicaSetStatusCounts(hostName, startTimeStr, endTimeStr,
                                        null);
                        long totalReplicaSets = (long) (rsStatus.getOrDefault("Ready", 0.0)
                                        + rsStatus.getOrDefault("NotReady", 0.0));

                        long totalServices = getServiceCount(hostName, startTimeStr, endTimeStr);
                        long totalStatefulSets = getStatefulSetCount(hostName, startTimeStr, endTimeStr);
                        long totalVolumes = getVolumeCount(hostName, startTimeStr, endTimeStr);
                        long totalPVs = getPVCount(hostName, startTimeStr, endTimeStr);
                        long totalPVCs = getPVCCount(hostName, startTimeStr, endTimeStr);
                        Map<String, Long> logCounts = getLogLevelCounts(hostName, startTimeStr, endTimeStr);

                        // Populate node overview for the requested node/host
                        Map<String, Object> nodeMap = new HashMap<>();
                        nodeMap.put("nodeName", hostName);
                        nodeMap.put("runningPods", totalPods);
                        nodeMap.put("deployments", totalDeployments);
                        nodeMap.put("daemonSets", totalDaemonSets);
                        nodeMap.put("replicaSets", totalReplicaSets);
                        nodeMap.put("totalNodes", totalNodes);
                        nodeMap.put("totalPods", totalPods);
                        nodeMap.put("totalDeployments", totalDeployments);
                        nodeMap.put("totalDaemonSets", totalDaemonSets);
                        nodeMap.put("totalReplicaSets", totalReplicaSets);
                        nodeMap.put("totalServices", totalServices);
                        nodeMap.put("totalStatefulSets", totalStatefulSets);
                        nodeMap.put("totalVolumes", totalVolumes);
                        nodeMap.put("totalPVs", totalPVs);
                        nodeMap.put("totalPVCs", totalPVCs);
                        nodeMap.put("infoLogs", logCounts.getOrDefault("info", 0L));
                        nodeMap.put("warnLogs", logCounts.getOrDefault("warn", 0L));
                        nodeMap.put("errorLogs", logCounts.getOrDefault("error", 0L));
                        nodeDataList.add(nodeMap);

                        // 3. Assemble Response
                        Map<String, Object> result = new HashMap<>();
                        result.put("nodeName", hostName);
                        result.put("nodeOverviews", nodeDataList);
                        result.put("totalNodes", totalNodes);
                        result.put("totalPods", totalPods);
                        result.put("totalDeployments", totalDeployments);
                        result.put("totalDaemonSets", totalDaemonSets);
                        result.put("totalReplicaSets", totalReplicaSets);
                        result.put("totalServices", totalServices);
                        result.put("totalStatefulSets", totalStatefulSets);
                        result.put("totalVolumes", totalVolumes);
                        result.put("totalPVs", totalPVs);
                        result.put("totalPVCs", totalPVCs);
                        result.put("infoLogs", logCounts.getOrDefault("info", 0L));
                        result.put("warnLogs", logCounts.getOrDefault("warn", 0L));
                        result.put("errorLogs", logCounts.getOrDefault("error", 0L));

                        return result;

                } catch (Exception e) {
                        throw new IOException("Error fetching cluster node overview: " + e.getMessage(), e);
                }
        }

        private long getServiceCount(String hostName, String startTimeStr, String endTimeStr) throws IOException {
                Instant start = Common.parseInstant(startTimeStr);
                Instant end = Common.parseInstant(endTimeStr);

                SearchResponse<Void> response = client.search(s -> s
                                .index("metrics-*")
                                .size(0)
                                .query(q -> q.bool(b -> b
                                                .filter(buildHostFilter(hostName))
                                                .filter(buildDatasetFilter("kubernetes.state_service"))
                                                .filter(f -> f.range(r -> r.date(d -> d.field("@timestamp")
                                                                .gte(start.toString()).lte(end.toString())
                                                                .format("strict_date_optional_time"))))))
                                .aggregations("total_count",
                                                a -> a.cardinality(c -> c.field("kubernetes.service.name.keyword"))),
                                Void.class);

                if (response.aggregations() != null && response.aggregations().containsKey("total_count")) {
                        return response.aggregations().get("total_count").cardinality().value();
                }
                return 0L;
        }

        private long getStatefulSetCount(String hostName, String startTimeStr, String endTimeStr) throws IOException {
                Instant start = Common.parseInstant(startTimeStr);
                Instant end = Common.parseInstant(endTimeStr);

                SearchResponse<Void> response = client.search(s -> s
                                .index("metrics-*")
                                .size(0)
                                .query(q -> q.bool(b -> b
                                                .filter(buildHostFilter(hostName))
                                                .filter(buildDatasetFilter("kubernetes.state_statefulset"))
                                                .filter(f -> f.range(r -> r.date(d -> d.field("@timestamp")
                                                                .gte(start.toString()).lte(end.toString())
                                                                .format("strict_date_optional_time"))))))
                                .aggregations("total_count",
                                                a -> a.cardinality(c -> c.field("kubernetes.statefulset.name.keyword"))),
                                Void.class);

                if (response.aggregations() != null && response.aggregations().containsKey("total_count")) {
                        return response.aggregations().get("total_count").cardinality().value();
                }
                return 0L;
        }

        private long getVolumeCount(String hostName, String startTimeStr, String endTimeStr) throws IOException {
                Instant start = Common.parseInstant(startTimeStr);
                Instant end = Common.parseInstant(endTimeStr);

                SearchResponse<Void> response = client.search(s -> s
                                .index("metrics-*")
                                .size(0)
                                .query(q -> q.bool(b -> b
                                                .filter(buildHostFilter(hostName))
                                                .filter(buildDatasetFilter("kubernetes.volume"))
                                                .filter(f -> f.range(r -> r.date(d -> d.field("@timestamp")
                                                                .gte(start.toString()).lte(end.toString())
                                                                .format("strict_date_optional_time"))))))
                                .aggregations("total_count",
                                                a -> a.cardinality(c -> c.field("kubernetes.volume.name.keyword"))),
                                Void.class);

                if (response.aggregations() != null && response.aggregations().containsKey("total_count")) {
                        return response.aggregations().get("total_count").cardinality().value();
                }
                return 0L;
        }

        private long getPVCount(String hostName, String startTimeStr, String endTimeStr) throws IOException {
                Instant start = Common.parseInstant(startTimeStr);
                Instant end = Common.parseInstant(endTimeStr);

                SearchResponse<Void> response = client.search(s -> s
                                .index("metrics-*")
                                .size(0)
                                .query(q -> q.bool(b -> b
                                                .filter(buildHostFilter(hostName))
                                                .filter(buildDatasetFilter("kubernetes.state_persistentvolume"))
                                                .filter(f -> f.range(r -> r.date(d -> d.field("@timestamp")
                                                                .gte(start.toString()).lte(end.toString())
                                                                .format("strict_date_optional_time"))))))
                                .aggregations("total_count",
                                                a -> a.cardinality(c -> c.field("kubernetes.persistentvolume.name.keyword"))),
                                Void.class);

                if (response.aggregations() != null && response.aggregations().containsKey("total_count")) {
                        return response.aggregations().get("total_count").cardinality().value();
                }
                return 0L;
        }

        private long getPVCCount(String hostName, String startTimeStr, String endTimeStr) throws IOException {
                Instant start = Common.parseInstant(startTimeStr);
                Instant end = Common.parseInstant(endTimeStr);

                SearchResponse<Void> response = client.search(s -> s
                                .index("metrics-*")
                                .size(0)
                                .query(q -> q.bool(b -> b
                                                .filter(buildHostFilter(hostName))
                                                .filter(buildDatasetFilter("kubernetes.state_persistentvolumeclaim"))
                                                .filter(f -> f.range(r -> r.date(d -> d.field("@timestamp")
                                                                .gte(start.toString()).lte(end.toString())
                                                                .format("strict_date_optional_time"))))))
                                .aggregations("total_count",
                                                a -> a.cardinality(
                                                                c -> c.field("kubernetes.persistentvolumeclaim.name.keyword"))),
                                Void.class);

                if (response.aggregations() != null && response.aggregations().containsKey("total_count")) {
                        return response.aggregations().get("total_count").cardinality().value();
                }
                return 0L;
        }

        private Map<String, Long> getLogLevelCounts(String hostName, String startTimeStr, String endTimeStr)
                        throws IOException {
                Instant start = Common.parseInstant(startTimeStr);
                Instant end = Common.parseInstant(endTimeStr);

                Map<String, co.elastic.clients.elasticsearch._types.query_dsl.Query> filtersMap = new HashMap<>();
                filtersMap.put("info", co.elastic.clients.elasticsearch._types.query_dsl.Query
                                .of(q -> q.bool(b -> b
                                                .should(s -> s.term(t -> t.field("log.level").value("info")))
                                                .should(s -> s.term(t -> t.field("log.level").value("INFO")))
                                                .should(s -> s.term(t -> t.field("log.level.keyword").value("info")))
                                                .should(s -> s.term(t -> t.field("log.level.keyword").value("INFO")))
                                                .should(s -> s.term(t -> t.field("stream").value("stdout"))))));
                filtersMap.put("warn", co.elastic.clients.elasticsearch._types.query_dsl.Query
                                .of(q -> q.bool(b -> b
                                                .should(s -> s.term(t -> t.field("log.level").value("warn")))
                                                .should(s -> s.term(t -> t.field("log.level").value("warning")))
                                                .should(s -> s.term(t -> t.field("log.level").value("WARN")))
                                                .should(s -> s.term(t -> t.field("log.level").value("WARNING")))
                                                .should(s -> s.term(t -> t.field("log.level.keyword").value("warn")))
                                                .should(s -> s.term(t -> t.field("log.level.keyword").value("WARN"))))));
                filtersMap.put("error", co.elastic.clients.elasticsearch._types.query_dsl.Query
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
                                .query(q -> q.bool(b -> b
                                                .filter(buildHostFilter(hostName))
                                                .filter(f -> f.range(r -> r.date(d -> d.field("@timestamp")
                                                                .gte(start.toString()).lte(end.toString())
                                                                .format("strict_date_optional_time"))))))
                                .aggregations("log_levels", a -> a.filters(fs -> fs.filters(f -> f.keyed(filtersMap)))),
                                Void.class);

                Map<String, Long> result = new HashMap<>();
                if (response.aggregations() != null && response.aggregations().containsKey("log_levels")) {
                        Map<String, co.elastic.clients.elasticsearch._types.aggregations.FiltersBucket> buckets = response
                                        .aggregations().get("log_levels").filters().buckets().keyed();

                        result.put("info", buckets.containsKey("info") ? buckets.get("info").docCount() : 0L);
                        result.put("warn", buckets.containsKey("warn") ? buckets.get("warn").docCount() : 0L);
                        result.put("error", buckets.containsKey("error") ? buckets.get("error").docCount() : 0L);
                } else {
                        result.put("info", 0L);
                        result.put("warn", 0L);
                        result.put("error", 0L);
                }

                return result;
        }

        public List<Map<String, Object>> getUniqueNamespaces(String hostName, String startTimeStr, String endTimeStr)
                        throws IOException {
                try {
                        Instant start = Common.parseInstant(startTimeStr);
                        Instant end = Common.parseInstant(endTimeStr);

                        // 1. Try with .keyword field first (standard for aggregations, prevents shard failures on text field)
                        List<Map<String, Object>> result = fetchUniqueNamespacesForField(hostName, start, end,
                                        "kubernetes.namespace.keyword");

                        if (!result.isEmpty()) {
                                return result;
                        }

                        // 2. Fallback to base field if .keyword returned empty
                        return fetchUniqueNamespacesForField(hostName, start, end, "kubernetes.namespace");

                } catch (Exception e) {
                        logger.error("Error fetching unique namespaces: {}", e.getMessage(), e);
                        throw new IOException("Error fetching unique namespaces: " + e.getMessage(), e);
                }
        }

        private List<Map<String, Object>> fetchUniqueNamespacesForField(String hostName, Instant start, Instant end,
                        String termField) {
                try {
                        SearchResponse<Void> response = client.search(s -> s
                                        .index("metrics-*")
                                        .size(0)
                                        .query(q -> q
                                                        .bool(b -> {
                                                                b.filter(f -> f
                                                                                .range(r -> r
                                                                                                .date(d -> d
                                                                                                                .field("@timestamp")
                                                                                                                .gte(start.toString())
                                                                                                                .lte(end.toString())
                                                                                                                .format("strict_date_optional_time")
                                                                                                                .timeZone(Common.TIME_ZONE))));
                                                                b.filter(f -> f.bool(hb -> hb
                                                                                .should(s1 -> s1.term(t -> t.field("host.hostname.keyword").value(hostName)))
                                                                                .should(s2 -> s2.term(t -> t.field("host.hostname").value(hostName)))
                                                                                .should(s3 -> s3.term(t -> t.field("host.name.keyword").value(hostName)))
                                                                                .should(s4 -> s4.term(t -> t.field("host.name").value(hostName)))
                                                                                .minimumShouldMatch("1")));
                                                                return b;
                                                        }))
                                        .aggregations("unique_namespaces", a -> a
                                                        .terms(t -> t
                                                                        .field(termField)
                                                                        .size(10000))),
                                        Void.class);

                        return processUniqueNamespacesResponse(response);
                } catch (Exception e) {
                        logger.warn("Failed to fetch unique namespaces for field {}: {}", termField, e.getMessage());
                        return Collections.emptyList();
                }
        }

        private List<Map<String, Object>> processUniqueNamespacesResponse(SearchResponse<Void> response) {
                List<Map<String, Object>> result = new ArrayList<>();

                if (response != null && response.aggregations() != null && response.aggregations().containsKey("unique_namespaces")) {
                        Aggregate agg = response.aggregations().get("unique_namespaces");
                        if (agg != null && agg.isSterms()) {
                                for (StringTermsBucket bucket : agg.sterms().buckets().array()) {
                                        Map<String, Object> item = new HashMap<>();
                                        item.put("key", bucket.key().stringValue());
                                        item.put("doc_count", bucket.docCount());
                                        result.add(item);
                                }
                        }
                }

                return result;
        }
}
