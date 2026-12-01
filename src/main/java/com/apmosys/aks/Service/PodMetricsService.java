package com.apmosys.aks.Service;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import com.apmosys.aks.Utils.Common;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.FieldValue;
import co.elastic.clients.elasticsearch._types.SortOrder;
import co.elastic.clients.elasticsearch._types.aggregations.AvgAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.DateHistogramAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.DateHistogramBucket;
import co.elastic.clients.elasticsearch._types.aggregations.FieldDateMath;
import co.elastic.clients.elasticsearch._types.aggregations.FilterAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsBucket;
import co.elastic.clients.elasticsearch._types.aggregations.TopMetrics;
import co.elastic.clients.elasticsearch._types.aggregations.TopMetricsAggregate;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import co.elastic.clients.util.NamedValue;
import lombok.RequiredArgsConstructor;

@Service
@RequiredArgsConstructor
public class PodMetricsService {

	private static final Logger log = LoggerFactory.getLogger(PodMetricsService.class);

	private final ElasticsearchClient client;

	@Autowired
	private ClusterMetadataService clusterMetadataService;

	@Value("${elasticsearch.metricsindex:metrics-*}")
	private String index;

	private String getIndex() {
		return (index != null && !index.isBlank()) ? index : "metrics-*";
	}

	private void applyHostFilter(co.elastic.clients.elasticsearch._types.query_dsl.BoolQuery.Builder b, String hostName) {
		b.filter(f -> f.bool(hb -> hb
				.should(s1 -> s1.term(t -> t.field("host.hostname.keyword").value(hostName)))
				.should(s2 -> s2.term(t -> t.field("host.hostname").value(hostName)))
				.should(s3 -> s3.term(t -> t.field("host.name.keyword").value(hostName)))
				.should(s4 -> s4.term(t -> t.field("host.name").value(hostName)))
				.should(s5 -> s5.matchPhrase(mp -> mp.field("host.hostname").query(hostName)))
				.should(s6 -> s6.matchPhrase(mp -> mp.field("host.name").query(hostName)))
				.minimumShouldMatch("1")));
	}

	private void applyNamespaceFilter(co.elastic.clients.elasticsearch._types.query_dsl.BoolQuery.Builder b, String namespace) {
		if (namespace != null && !namespace.isBlank()) {
			b.filter(f -> f.bool(nb -> nb
					.should(s1 -> s1.matchPhrase(mp -> mp.field("kubernetes.namespace").query(namespace)))
					.should(s2 -> s2.matchPhrase(mp -> mp.field("kubernetes.namespace.keyword").query(namespace)))
					.should(s3 -> s3.term(t -> t.field("kubernetes.namespace.keyword").value(namespace)))
					.should(s4 -> s4.term(t -> t.field("kubernetes.namespace").value(namespace)))
					.minimumShouldMatch("1")));
		}
	}

	private void applyPodNamesFilter(co.elastic.clients.elasticsearch._types.query_dsl.BoolQuery.Builder b, List<String> podNames) {
		if (podNames != null && !podNames.isEmpty()) {
			b.filter(f -> f.bool(sb -> {
				for (String name : podNames) {
					if (name != null && !name.isBlank()) {
						sb.should(s1 -> s1.matchPhrase(mp -> mp.field("kubernetes.pod.name").query(name)));
						sb.should(s2 -> s2.matchPhrase(mp -> mp.field("kubernetes.pod.name.keyword").query(name)));
						sb.should(s3 -> s3.term(t -> t.field("kubernetes.pod.name.keyword").value(name)));
					}
				}
				sb.minimumShouldMatch("1");
				return sb;
			}));
		}
	}

	public Map<String, List<Map<String, Object>>> getPodCpuUsage(String hostName, String startTimeStr,
			String endTimeStr, String namespace, List<String> podNames) throws IOException {

		return getPodMetrics(hostName, startTimeStr, endTimeStr, "kubernetes.pod.cpu.usage.node.pct", "cpu_usage",
				namespace, podNames);
	}

	public Map<String, List<Map<String, Object>>> getPodMemoryUsage(String hostName, String startTimeStr,
			String endTimeStr, String namespace, List<String> podNames) throws IOException {
		return getPodMetrics(hostName, startTimeStr, endTimeStr, "kubernetes.pod.memory.usage.node.pct", "memory_usage",
				namespace, podNames);
	}

	public Map<String, List<Map<String, Object>>> getPodCpuLimitUsage(String hostName, String startTimeStr,
			String endTimeStr, String namespace, List<String> podNames) throws IOException {

		return getPodLimitMetrics(hostName, startTimeStr, endTimeStr, "kubernetes.pod.cpu.usage.limit.pct",
				"cpu_limit_usage", namespace, podNames);
	}

	public Map<String, List<Map<String, Object>>> getPodMemoryLimitUsage(String hostName, String startTimeStr,
			String endTimeStr, String namespace, List<String> podNames) throws IOException {
		return getPodLimitMetrics(hostName, startTimeStr, endTimeStr, "kubernetes.pod.memory.usage.limit.pct",
				"memory_limit_usage", namespace, podNames);
	}

	public Map<String, List<Map<String, Object>>> getPodWorkingSetMemoryLimitUsage(String hostName, String startTimeStr,
			String endTimeStr, String namespace, List<String> podNames) throws IOException {
		return getPodLimitMetrics(hostName, startTimeStr, endTimeStr, "kubernetes.pod.memory.working_set.limit.pct",
				"memory_working_set_limit_usage", namespace, podNames);
	}

	public Map<String, List<Map<String, Object>>> getPodNetworkTxBytes(String hostName, String startTimeStr,
			String endTimeStr, String namespace, List<String> podNames) throws IOException {

		return getPodNetworkMetrics(hostName, startTimeStr, endTimeStr, "kubernetes.pod.network.tx.bytes",
				"network_tx_bytes", namespace, podNames);
	}

	public Map<String, List<Map<String, Object>>> getPodNetworkRxBytes(String hostName, String startTimeStr,
			String endTimeStr, String namespace, List<String> podNames) throws IOException {
		return getPodNetworkMetrics(hostName, startTimeStr, endTimeStr, "kubernetes.pod.network.rx.bytes",
				"network_rx_bytes", namespace, podNames);
	}

	private Map<String, List<Map<String, Object>>> getPodMetrics(String hostName, String startTimeStr,
			String endTimeStr, String metricField, String responseKey, String namespace,
			List<String> podNames) throws IOException {

		Instant start = Common.parseInstant(startTimeStr);
		Instant end = Common.parseInstant(endTimeStr);
		Duration duration = Duration.between(start, end);
		String intervalString = Common.getInterval(duration);

		// 1. Try keyword field first
		Map<String, List<Map<String, Object>>> result = executePodMetrics(hostName, start, end, intervalString,
				metricField, responseKey, namespace, podNames, "kubernetes.pod.name.keyword");
		if (result != null && !result.isEmpty()) {
			return result;
		}

		// 2. Fallback to base field
		return executePodMetrics(hostName, start, end, intervalString, metricField, responseKey, namespace,
				podNames, "kubernetes.pod.name");
	}

	private Map<String, List<Map<String, Object>>> executePodMetrics(String hostName, Instant start, Instant end,
			String intervalString, String metricField, String responseKey, String namespace,
			List<String> podNames, String podField) {

		try {
			SearchResponse<Void> response = client.search(s -> s.index(getIndex()).size(0).query(q -> q.bool(b -> {
				applyHostFilter(b, hostName);
				b.filter(f -> f.bool(db -> db
						.should(s1 -> s1.matchPhrase(m -> m.field("data_stream.dataset").query("kubernetes.pod")))
						.should(s2 -> s2.matchPhrase(m -> m.field("event.dataset").query("kubernetes.pod")))
						.should(s3 -> s3.term(t -> t.field("data_stream.dataset").value("kubernetes.pod")))
						.should(s4 -> s4.term(t -> t.field("event.dataset").value("kubernetes.pod")))
						.should(s5 -> s5.exists(e -> e.field(metricField)))
						.minimumShouldMatch("1")));
				b.filter(f -> f.range(r -> r.date(d -> d.field("@timestamp").gte(start.toString()).lte(end.toString())
						.format("strict_date_optional_time"))));
				applyNamespaceFilter(b, namespace);
				applyPodNamesFilter(b, podNames);
				return b;
			})).aggregations("0", a -> a.dateHistogram(dh -> dh.field("@timestamp")
					.fixedInterval(t -> t.time(intervalString)).timeZone(Common.TIME_ZONE).minDocCount(0)
			).aggregations("1",
					sub -> sub
							.terms(t -> t.field(podField).size(10000)
									.order(NamedValue.of("2-bucket>2-metric", SortOrder.Desc)))
							.aggregations("2-bucket",
									sub2 -> sub2.filter(f -> f.exists(e -> e.field(metricField))).aggregations(
											"2-metric", sub3 -> sub3.avg(avg -> avg.field(metricField)))))),
					Void.class);

			return processResponse(response, start, end, intervalString, responseKey);

		} catch (Exception e) {
			log.warn("Error fetching pod metrics for field {} with podField {}: {}", metricField, podField, e.getMessage());
			return new HashMap<>();
		}
	}

	private Map<String, List<Map<String, Object>>> getPodLimitMetrics(String hostName, String startTimeStr,
			String endTimeStr, String metricField, String responseKey, String namespace, List<String> podNames)
			throws IOException {

		Instant start = Common.parseInstant(startTimeStr);
		Instant end = Common.parseInstant(endTimeStr);
		Duration duration = Duration.between(start, end);
		String intervalString = Common.getInterval(duration);

		// 1. Try keyword field first
		Map<String, List<Map<String, Object>>> result = executePodLimitMetrics(hostName, start, end, intervalString,
				metricField, responseKey, namespace, podNames, "kubernetes.pod.name.keyword");
		if (result != null && !result.isEmpty()) {
			return result;
		}

		// 2. Fallback to base field
		return executePodLimitMetrics(hostName, start, end, intervalString, metricField, responseKey, namespace,
				podNames, "kubernetes.pod.name");
	}

	private Map<String, List<Map<String, Object>>> executePodLimitMetrics(String hostName, Instant start, Instant end,
			String intervalString, String metricField, String responseKey, String namespace, List<String> podNames,
			String podField) {

		try {
			SearchResponse<Void> response = client.search(s -> s.index(getIndex()).size(0).query(q -> q.bool(b -> {
				applyHostFilter(b, hostName);
				b.filter(f -> f.bool(db -> db
						.should(s1 -> s1.matchPhrase(m -> m.field("data_stream.dataset").query("kubernetes.pod")))
						.should(s2 -> s2.matchPhrase(m -> m.field("event.dataset").query("kubernetes.pod")))
						.should(s3 -> s3.term(t -> t.field("data_stream.dataset").value("kubernetes.pod")))
						.should(s4 -> s4.term(t -> t.field("event.dataset").value("kubernetes.pod")))
						.should(s5 -> s5.exists(e -> e.field(metricField)))
						.minimumShouldMatch("1")));
				b.filter(f -> f.exists(e -> e.field(metricField)));
				applyNamespaceFilter(b, namespace);
				applyPodNamesFilter(b, podNames);
				b.filter(f -> f.range(r -> r.date(d -> d.field("@timestamp").gte(start.toString()).lte(end.toString())
						.format("strict_date_optional_time"))));
				return b;
			})).aggregations("0",
					a -> a.dateHistogram(dh -> dh.field("@timestamp").fixedInterval(t -> t.time(intervalString))
							.timeZone(Common.TIME_ZONE).minDocCount(0))
							.aggregations("1",
									sub -> sub
											.terms(t -> t.field(podField).size(10000)
													.order(NamedValue.of("2", SortOrder.Desc)))
											.aggregations("2", sub2 -> sub2.avg(avg -> avg.field(metricField))))),
					Void.class);

			return processLimitResponse(response, start, end, intervalString, responseKey);

		} catch (Exception e) {
			log.warn("Error fetching pod limit metrics for field {} with podField {}: {}", metricField, podField, e.getMessage());
			return new HashMap<>();
		}
	}

	private Map<String, List<Map<String, Object>>> getPodNetworkMetrics(String hostName, String startTimeStr,
			String endTimeStr, String metricField, String responseKey, String namespace, List<String> podNames)
			throws IOException {

		Instant start = Common.parseInstant(startTimeStr);
		Instant end = Common.parseInstant(endTimeStr);
		Duration duration = Duration.between(start, end);
		String intervalString = Common.getInterval(duration);

		// 1. Try keyword field first
		Map<String, List<Map<String, Object>>> result = executePodNetworkMetrics(hostName, start, end, intervalString,
				metricField, responseKey, namespace, podNames, "kubernetes.pod.name.keyword");
		if (result != null && !result.isEmpty()) {
			return result;
		}

		// 2. Fallback to base field
		return executePodNetworkMetrics(hostName, start, end, intervalString, metricField, responseKey, namespace,
				podNames, "kubernetes.pod.name");
	}

	private Map<String, List<Map<String, Object>>> executePodNetworkMetrics(String hostName, Instant start, Instant end,
			String intervalString, String metricField, String responseKey, String namespace, List<String> podNames,
			String podField) {

		try {
			SearchResponse<Void> response = client.search(s -> s.index(getIndex()).size(0).query(q -> q.bool(b -> {
				applyHostFilter(b, hostName);
				b.filter(f -> f.bool(db -> db
						.should(s1 -> s1.matchPhrase(m -> m.field("data_stream.dataset").query("kubernetes.pod")))
						.should(s2 -> s2.matchPhrase(m -> m.field("event.dataset").query("kubernetes.pod")))
						.should(s3 -> s3.term(t -> t.field("data_stream.dataset").value("kubernetes.pod")))
						.should(s4 -> s4.term(t -> t.field("event.dataset").value("kubernetes.pod")))
						.should(s5 -> s5.exists(e -> e.field(metricField)))
						.minimumShouldMatch("1")));
				applyNamespaceFilter(b, namespace);
				applyPodNamesFilter(b, podNames);
				b.filter(f -> f.range(r -> r.date(d -> d.field("@timestamp").gte(start.toString()).lte(end.toString())
						.format("strict_date_optional_time"))));
				return b;
			})).aggregations("0", a -> a.dateHistogram(dh -> dh.field("@timestamp")
					.fixedInterval(t -> t.time(intervalString)).timeZone(Common.TIME_ZONE)
					.extendedBounds(eb -> eb.min(FieldDateMath.of(fdm -> fdm.value((double) start.toEpochMilli())))
							.max(FieldDateMath.of(fdm -> fdm.value((double) end.toEpochMilli())))))
					.aggregations("1",
							sub -> sub
									.terms(t -> t.field(podField).size(10000)
											.order(NamedValue.of("_key", SortOrder.Asc)))
									.aggregations("2-bucket",
											sub2 -> sub2
													.filter(f -> f.exists(e -> e.field(metricField)))
													.aggregations("2-metric",
															sub3 -> sub3.topMetrics(tm -> tm
																	.metrics(m -> m.field(metricField)).size(1)
																	.sort(sort -> sort.field(f -> f.field("@timestamp")
																			.order(SortOrder.Desc)))))))),
					Void.class);

			return processNetworkResponse(response, start, end, intervalString, metricField, responseKey);

		} catch (Exception e) {
			log.warn("Error fetching pod network metrics for field {} with podField {}: {}", metricField, podField, e.getMessage());
			return new HashMap<>();
		}
	}

	private Map<String, List<Map<String, Object>>> processResponse(SearchResponse<Void> response, Instant start,
			Instant end, String interval, String responseKey) {
		Map<String, List<Map<String, Object>>> rawDataByPod = new HashMap<>();

		if (response == null || response.aggregations() == null || !response.aggregations().containsKey("0")) {
			return rawDataByPod;
		}

		DateHistogramAggregate dateHistogram = response.aggregations().get("0").dateHistogram();

		List<DateHistogramBucket> timeBuckets = dateHistogram.buckets().array();
		for (DateHistogramBucket timeBucket : timeBuckets) {

			long epochMillis = timeBucket.key();
			String timeBucketKey = Common.dateTimeFormatter
					.format(ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.of(Common.TIME_ZONE)));
			timeBucketKey = Common.formatTime(timeBucketKey, interval);

			if (!timeBucket.aggregations().containsKey("1")) {
				continue;
			}
			StringTermsAggregate podTerms = timeBucket.aggregations().get("1").sterms();

			for (StringTermsBucket podBucket : podTerms.buckets().array()) {
				String podName = podBucket.key().stringValue();

				double value = 0.0;
				if (podBucket.aggregations().containsKey("2-bucket")) {
					FilterAggregate filterAgg = podBucket.aggregations().get("2-bucket").filter();
					if (filterAgg.aggregations().containsKey("2-metric") && filterAgg.aggregations().get("2-metric").isAvg()
							&& filterAgg.aggregations().get("2-metric").avg() != null) {
						AvgAggregate avgAgg = filterAgg.aggregations().get("2-metric").avg();
						value = avgAgg.value();
					}
				}

				if (Double.isInfinite(value) || Double.isNaN(value)) {
					value = 0.0;
				} else {
					value = BigDecimal.valueOf(value).setScale(3, RoundingMode.HALF_UP).doubleValue();
				}

				Map<String, Object> dataPoint = new HashMap<>();
				dataPoint.put("time_bucket", timeBucketKey);
				dataPoint.put(responseKey, value * 100);

				rawDataByPod.computeIfAbsent(podName, k -> new ArrayList<>()).add(dataPoint);
			}
		}

		return fillMissingBucketsForResponse(rawDataByPod, start, end, interval, responseKey);
	}

	private Map<String, List<Map<String, Object>>> processLimitResponse(SearchResponse<Void> response, Instant start,
			Instant end, String interval, String responseKey) {
		Map<String, List<Map<String, Object>>> rawDataByPod = new HashMap<>();

		if (response == null || response.aggregations() == null || !response.aggregations().containsKey("0")) {
			return rawDataByPod;
		}

		DateHistogramAggregate dateHistogram = response.aggregations().get("0").dateHistogram();

		List<DateHistogramBucket> timeBuckets = dateHistogram.buckets().array();
		for (DateHistogramBucket timeBucket : timeBuckets) {

			long epochMillis = timeBucket.key();
			String timeBucketKey = Common.dateTimeFormatter
					.format(ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.of(Common.TIME_ZONE)));
			timeBucketKey = Common.formatTime(timeBucketKey, interval);

			if (!timeBucket.aggregations().containsKey("1")) {
				continue;
			}
			StringTermsAggregate podTerms = timeBucket.aggregations().get("1").sterms();

			for (StringTermsBucket podBucket : podTerms.buckets().array()) {
				String podName = podBucket.key().stringValue();

				double value = 0.0;
				if (podBucket.aggregations().containsKey("2") && podBucket.aggregations().get("2").isAvg()
						&& podBucket.aggregations().get("2").avg() != null) {
					AvgAggregate avgAgg = podBucket.aggregations().get("2").avg();
					value = avgAgg.value();
				}

				if (Double.isInfinite(value) || Double.isNaN(value)) {
					value = 0.0;
				} else {
					value = BigDecimal.valueOf(value).setScale(3, RoundingMode.HALF_UP).doubleValue();
				}

				Map<String, Object> dataPoint = new HashMap<>();
				dataPoint.put("time_bucket", timeBucketKey);
				dataPoint.put(responseKey, value * 100);

				rawDataByPod.computeIfAbsent(podName, k -> new ArrayList<>()).add(dataPoint);
			}
		}

		return fillMissingBucketsForResponse(rawDataByPod, start, end, interval, responseKey);
	}

	private Map<String, List<Map<String, Object>>> processNetworkResponse(SearchResponse<Void> response, Instant start,
			Instant end, String interval, String metricField, String responseKey) {
		Map<String, List<Map<String, Object>>> rawDataByPod = new HashMap<>();

		if (response == null || response.aggregations() == null || !response.aggregations().containsKey("0")) {
			return rawDataByPod;
		}

		DateHistogramAggregate dateHistogram = response.aggregations().get("0").dateHistogram();

		List<DateHistogramBucket> timeBuckets = dateHistogram.buckets().array();

		for (DateHistogramBucket timeBucket : timeBuckets) {

			long epochMillis = timeBucket.key();
			String timeBucketKey = Common.dateTimeFormatter
					.format(ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.of(Common.TIME_ZONE)));
			timeBucketKey = Common.formatTime(timeBucketKey, interval);

			if (!timeBucket.aggregations().containsKey("1")) {
				continue;
			}
			StringTermsAggregate podTerms = timeBucket.aggregations().get("1").sterms();

			for (StringTermsBucket podBucket : podTerms.buckets().array()) {
				String podName = podBucket.key().stringValue();
				double value = 0.0;

				if (podBucket.aggregations().containsKey("2-bucket")) {
					FilterAggregate filterAgg = podBucket.aggregations().get("2-bucket").filter();
					if (filterAgg.aggregations().containsKey("2-metric")) {
						TopMetricsAggregate topMetrics = filterAgg.aggregations().get("2-metric").topMetrics();
						if (!topMetrics.top().isEmpty()) {
							TopMetrics topMetricItem = topMetrics.top().get(0);
							if (!topMetricItem.metrics().isEmpty()) {
								FieldValue fieldValue = topMetricItem.metrics().containsKey(metricField)
										? topMetricItem.metrics().get(metricField)
										: topMetricItem.metrics().values().iterator().next();
								if (fieldValue != null) {
									if (fieldValue.isDouble()) {
										value = fieldValue.doubleValue();
									} else if (fieldValue.isLong()) {
										value = (double) fieldValue.longValue();
									}
								}
							}
						}
					}
				}

				if (Double.isInfinite(value) || Double.isNaN(value)) {
					value = 0.0;
				} else {
					value = BigDecimal.valueOf(value).setScale(3, RoundingMode.HALF_UP).doubleValue();
				}

				Map<String, Object> dataPoint = new HashMap<>();
				dataPoint.put("time_bucket", timeBucketKey);
				dataPoint.put(responseKey, value);

				rawDataByPod.computeIfAbsent(podName, k -> new ArrayList<>()).add(dataPoint);
			}
		}

		return fillMissingBucketsForResponse(rawDataByPod, start, end, interval, responseKey);
	}

	private Map<String, List<Map<String, Object>>> fillMissingBucketsForResponse(
			Map<String, List<Map<String, Object>>> rawDataByPod, Instant start, Instant end, String interval,
			String responseKey) {
		Map<String, List<Map<String, Object>>> finalResult = new HashMap<>();

		for (Map.Entry<String, List<Map<String, Object>>> entry : rawDataByPod.entrySet()) {
			String podName = entry.getKey();
			List<Map<String, Object>> podData = entry.getValue();

			List<Map<String, Object>> filledData = Common.fillMissingBuckets(podData, start, end, interval);

			for (Map<String, Object> point : filledData) {
				point.putIfAbsent(responseKey, null);
			}

			finalResult.put(podName, filledData);
		}

		List<Map.Entry<String, List<Map<String, Object>>>> entryList = new ArrayList<>(finalResult.entrySet());
		entryList.sort((e1, e2) -> {
			double val1 = getLastBucketValue(e1.getValue(), responseKey, interval);
			double val2 = getLastBucketValue(e2.getValue(), responseKey, interval);
			return Double.compare(val2, val1);
		});

		Map<String, List<Map<String, Object>>> sortedResult = new java.util.LinkedHashMap<>();
		for (Map.Entry<String, List<Map<String, Object>>> entry : entryList) {
			sortedResult.put(entry.getKey(), entry.getValue());
		}

		return sortedResult;
	}

	private double getLastBucketValue(List<Map<String, Object>> data, String responseKey, String interval) {
		if (data == null || data.isEmpty()) {
			return 0.0;
		}
		boolean isMinutes = !"1d".equals(interval) && !"1h".equals(interval);
		int index = data.size() - 1;
		if (isMinutes && data.size() >= 2) {
			index = data.size() - 2;
		}
		Map<String, Object> bucket = data.get(index);
		Object valObj = bucket.get(responseKey);
		if (valObj instanceof Number) {
			return ((Number) valObj).doubleValue();
		}
		return 0.0;
	}

	public List<Map<String, Object>> getPodStatus(String hostName, String startTimeStr, String endTimeStr,
			String namespace, List<String> podNames) throws IOException {

		Instant start = Common.parseInstant(startTimeStr);
		Instant end = Common.parseInstant(endTimeStr);

		// 1. Try keyword pod name with keyword status fields (prevents fielddata disabled on text fields)
		List<Map<String, Object>> result = executePodStatus(hostName, start, end, namespace, podNames,
				"kubernetes.pod.name.keyword",
				"kubernetes.pod.status.phase.keyword",
				"kubernetes.pod.status.ready.keyword",
				"kubernetes.pod.status.scheduled.keyword");
		if (result != null && !result.isEmpty()) {
			return result;
		}

		// 2. Fallback to base status fields with keyword pod name
		result = executePodStatus(hostName, start, end, namespace, podNames,
				"kubernetes.pod.name.keyword",
				"kubernetes.pod.status.phase",
				"kubernetes.pod.status.ready",
				"kubernetes.pod.status.scheduled");
		if (result != null && !result.isEmpty()) {
			return result;
		}

		// 3. Fallback to base pod name with keyword status fields
		result = executePodStatus(hostName, start, end, namespace, podNames,
				"kubernetes.pod.name",
				"kubernetes.pod.status.phase.keyword",
				"kubernetes.pod.status.ready.keyword",
				"kubernetes.pod.status.scheduled.keyword");
		if (result != null && !result.isEmpty()) {
			return result;
		}

		// 4. Fallback to all base fields
		return executePodStatus(hostName, start, end, namespace, podNames,
				"kubernetes.pod.name",
				"kubernetes.pod.status.phase",
				"kubernetes.pod.status.ready",
				"kubernetes.pod.status.scheduled");
	}

	private List<Map<String, Object>> executePodStatus(String hostName, Instant start, Instant end,
			String namespace, List<String> podNames, String podField,
			String phaseField, String readyField, String scheduledField) {

		try {
			SearchResponse<Void> response = client.search(s -> s.index(getIndex()).size(0).query(q -> q.bool(b -> {
				applyHostFilter(b, hostName);
				b.filter(f -> f.bool(db -> db
						.should(s1 -> s1.matchPhrase(m -> m.field("data_stream.dataset").query("kubernetes.state_pod")))
						.should(s2 -> s2.matchPhrase(m -> m.field("event.dataset").query("kubernetes.state_pod")))
						.should(s3 -> s3.term(t -> t.field("data_stream.dataset").value("kubernetes.state_pod")))
						.should(s4 -> s4.term(t -> t.field("event.dataset").value("kubernetes.state_pod")))
						.should(s5 -> s5.exists(e -> e.field("kubernetes.pod.status.phase")))
						.minimumShouldMatch("1")));
				applyNamespaceFilter(b, namespace);
				applyPodNamesFilter(b, podNames);
				b.filter(f -> f.range(r -> r.date(d -> d.field("@timestamp").gte(start.toString()).lte(end.toString())
						.format("strict_date_optional_time"))));
				return b;
			})).aggregations(
					"0", a -> a
							.terms(t -> t
									.field(podField).size(10000).order(
											NamedValue.of("_key", SortOrder.Asc)))
							.aggregations("1-bucket", sub -> sub
									.filter(f -> f.exists(e -> e.field("kubernetes.pod.status.phase")))
									.aggregations("1-metric",
											sub2 -> sub2.topMetrics(tm -> tm
													.metrics(m -> m.field(phaseField)).size(1)
													.sort(sort -> sort
															.field(f -> f.field("@timestamp").order(SortOrder.Desc))))))
							.aggregations("2-bucket", sub -> sub
									.filter(f -> f.exists(e -> e.field("kubernetes.pod.status.ready")))
									.aggregations("2-metric",
											sub2 -> sub2.topMetrics(tm -> tm
													.metrics(m -> m.field(readyField)).size(1)
													.sort(sort -> sort
															.field(f -> f.field("@timestamp").order(SortOrder.Desc))))))
							.aggregations("3-bucket", sub -> sub
									.filter(f -> f.exists(e -> e.field("kubernetes.pod.status.scheduled")))
									.aggregations("3-metric",
											sub2 -> sub2.topMetrics(tm -> tm
													.metrics(m -> m.field(scheduledField)).size(1)
													.sort(sort -> sort.field(
															f -> f.field("@timestamp").order(SortOrder.Desc))))))),
					Void.class);

			return processStatusResponse(response, phaseField, readyField, scheduledField);

		} catch (Exception e) {
			log.warn("Error fetching pod status with podField {}: {}", podField, e.getMessage());
			return new ArrayList<>();
		}
	}

	private List<Map<String, Object>> processStatusResponse(SearchResponse<Void> response,
			String phaseField, String readyField, String scheduledField) {
		List<Map<String, Object>> podStatusList = new ArrayList<>();

		if (response == null || response.aggregations() == null || !response.aggregations().containsKey("0")) {
			return podStatusList;
		}

		StringTermsAggregate podTerms = response.aggregations().get("0").sterms();

		for (StringTermsBucket podBucket : podTerms.buckets().array()) {
			String podName = podBucket.key().stringValue();
			Map<String, Object> podStatus = new HashMap<>();
			podStatus.put("pod_name", podName);

			// Phase
			String phase = getTopMetricStringValue(podBucket, "1-bucket", "1-metric", phaseField);
			podStatus.put("phase", phase);

			// Ready
			String ready = getTopMetricStringValue(podBucket, "2-bucket", "2-metric", readyField);
			podStatus.put("ready", ready);

			// Scheduled
			String scheduled = getTopMetricStringValue(podBucket, "3-bucket", "3-metric", scheduledField);
			podStatus.put("scheduled", scheduled);

			podStatusList.add(podStatus);
		}

		return podStatusList;
	}

	private String getTopMetricStringValue(StringTermsBucket podBucket, String bucketName, String metricName,
			String fieldName) {
		if (podBucket.aggregations() == null || !podBucket.aggregations().containsKey(bucketName)) {
			return "unknown";
		}
		FilterAggregate filterAgg = podBucket.aggregations().get(bucketName).filter();

		if (filterAgg.aggregations() == null || !filterAgg.aggregations().containsKey(metricName)) {
			return "unknown";
		}
		TopMetricsAggregate topMetrics = filterAgg.aggregations().get(metricName).topMetrics();

		if (topMetrics.top() != null && !topMetrics.top().isEmpty()) {
			TopMetrics topMetricItem = topMetrics.top().get(0);
			if (topMetricItem.metrics() != null && !topMetricItem.metrics().isEmpty()) {
				FieldValue fieldValue = topMetricItem.metrics().containsKey(fieldName)
						? topMetricItem.metrics().get(fieldName)
						: topMetricItem.metrics().values().iterator().next();
				if (fieldValue != null) {
					if (fieldValue.isString()) {
						return fieldValue.stringValue();
					}
					if (fieldValue.isBoolean()) {
						return String.valueOf(fieldValue.booleanValue());
					}
					if (fieldValue.isLong()) {
						return String.valueOf(fieldValue.longValue());
					}
					if (fieldValue.isDouble()) {
						return String.valueOf(fieldValue.doubleValue());
					}
				}
			}
		}
		return "unknown";
	}

	public List<Map<String, Object>> getUniquePods(String hostName, String startTimeStr, String endTimeStr)
			throws IOException {

		Instant start = Common.parseInstant(startTimeStr);
		Instant end = Common.parseInstant(endTimeStr);

		// 1. Try keyword field first
		List<Map<String, Object>> result = executeUniquePods(hostName, start, end, "kubernetes.pod.name.keyword");
		if (result != null && !result.isEmpty()) {
			return result;
		}

		// 2. Fallback to base field
		return executeUniquePods(hostName, start, end, "kubernetes.pod.name");
	}

	private List<Map<String, Object>> executeUniquePods(String hostName, Instant start, Instant end, String podField) {
		try {
			SearchResponse<Void> response = client.search(s -> s
					.index(getIndex())
					.size(0)
					.query(q -> q.bool(b -> {
						applyHostFilter(b, hostName);
						b.filter(f -> f.range(r -> r.date(d -> d.field("@timestamp")
								.gte(start.toString()).lte(end.toString()).format("strict_date_optional_time"))));
						return b;
					}))
					.aggregations("unique_pod", a -> a
							.terms(t -> t.field(podField).size(10000))),
					Void.class);

			return processUniquePodsResponse(response);

		} catch (Exception e) {
			log.warn("Error fetching unique pods with field {}: {}", podField, e.getMessage());
			return new ArrayList<>();
		}
	}

	private List<Map<String, Object>> processUniquePodsResponse(SearchResponse<Void> response) {
		List<Map<String, Object>> result = new ArrayList<>();

		if (response == null || response.aggregations() == null || !response.aggregations().containsKey("unique_pod")) {
			return result;
		}

		StringTermsAggregate agg = response.aggregations().get("unique_pod").sterms();
		for (StringTermsBucket bucket : agg.buckets().array()) {
			Map<String, Object> item = new HashMap<>();
			item.put("key", bucket.key().stringValue());
			item.put("doc_count", bucket.docCount());
			result.add(item);
		}

		return result;
	}

	public List<Map<String, Object>> getAllPodMetrics(List<String> clusterAppIdList, String st, String et) throws IOException {

		Map<String, List<Map<String, Object>>> nodeData =
				clusterMetadataService.getNodesByClusterAndAppId(clusterAppIdList);

		List<String> hostList = nodeData.values().stream()
				.flatMap(List::stream)
				.map(n -> (String) n.get("nodeName"))
				.filter(Objects::nonNull)
				.collect(Collectors.toList());

		List<CompletableFuture<List<Map<String, Object>>>> futures = hostList.stream()
				.map(host -> CompletableFuture.supplyAsync(() -> {
					try {
						return getPodStatus(host, st, et, null, null);
					} catch (IOException e) {
						log.error("Error fetching pod status for host {}: {}", host, e.getMessage());
						return Collections.<Map<String, Object>>emptyList();
					}
				}))
				.collect(Collectors.toList());

		return futures.stream()
				.map(CompletableFuture::join)
				.flatMap(List::stream)
				.collect(Collectors.toList());
	}

}
