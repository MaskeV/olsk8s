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
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import com.apmosys.aks.Utils.Common;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.SortOrder;
import co.elastic.clients.elasticsearch._types.aggregations.DateHistogramAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.DateHistogramBucket;
import co.elastic.clients.elasticsearch._types.aggregations.MaxAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsBucket;
import co.elastic.clients.elasticsearch.core.SearchRequest;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import co.elastic.clients.json.JsonData;
import co.elastic.clients.util.NamedValue;
import lombok.RequiredArgsConstructor;

@Service
@RequiredArgsConstructor
public class ApiserverMetricsService {

	private final ElasticsearchClient client;

	private static final Logger logger = LoggerFactory.getLogger(ApiserverMetricsService.class);

	public static final String timezone = "Asia/Kolkata";

	@Value("${elasticsearch.metricsindex:metrics-*}")
	private String index;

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

	private String getIndex() {
		return (index != null && !index.trim().isEmpty()) ? index : "metrics-*";
	}

	public Map<String, List<Map<String, Object>>> getApiServerRequestRate(String startTimeStr, String endTimeStr,
			String hostName) throws IOException {

		return getApiServerMetrics(startTimeStr, endTimeStr, "kubernetes.apiserver.request.count", "request_rate",
				hostName);
	}

	public Map<String, List<Map<String, Object>>> getApiServerWatchEventSizes(String startTimeStr, String endTimeStr,
			String hostName) throws IOException {

		return getApiServerWatchMetrics(startTimeStr, endTimeStr, hostName);
	}

	private Map<String, List<Map<String, Object>>> getApiServerMetrics(String startTimeStr, String endTimeStr,
			String metricField, String responseKey, String hostName) throws IOException {

		try {
			Instant start = Common.parseInstant(startTimeStr);
			Instant end = Common.parseInstant(endTimeStr);
			Duration duration = Duration.between(start, end);
			String intervalString = Common.getInterval(duration);

			SearchResponse<Void> response = client.search(
					s -> s.index(getIndex()).size(0).query(q -> q.bool(b -> b
							.filter(buildHostFilter(hostName))
							.filter(buildDatasetFilter("kubernetes.apiserver"))
							.filter(f -> f.range(r -> r.date(d -> d.field("@timestamp").gte(start.toString())
									.lte(end.toString()).format("strict_date_optional_time"))))))
							.aggregations("by_time", a -> a
									.dateHistogram(
											dh -> dh.field("@timestamp").fixedInterval(t -> t.time(intervalString))
													.timeZone(Common.TIME_ZONE).minDocCount(0))
									.aggregations("by_resource",
											ar -> ar.terms(t -> t.field("kubernetes.apiserver.request.resource.keyword")
													.size(10000).order(NamedValue.of("_key", SortOrder.Asc)))
													.aggregations("metric", m -> m.max(mx -> mx.field(metricField))))),
					Void.class);

			return processApiServerResponse(response, start, end, intervalString, responseKey);

		} catch (Exception e) {
			logger.error("Error fetching API server metrics for field {}: {}", metricField, e.getMessage(), e);
			throw new IOException("Error fetching API server metrics for field " + metricField + ": " + e.getMessage(),
					e);
		}
	}

	private Map<String, List<Map<String, Object>>> processApiServerResponse(SearchResponse<Void> response,
			Instant start, Instant end, String interval, String responseKey) {

		Map<String, List<Map<String, Object>>> rawDataByResource = new HashMap<>();

		if (response == null || response.aggregations() == null || !response.aggregations().containsKey("by_time")) {
			return rawDataByResource;
		}

		DateHistogramAggregate timeAgg = response.aggregations().get("by_time").dateHistogram();

		for (DateHistogramBucket timeBucket : timeAgg.buckets().array()) {

			String timeKey = Common.formatTime(Common.dateTimeFormatter.format(
					ZonedDateTime.ofInstant(Instant.ofEpochMilli(timeBucket.key()), ZoneId.of(Common.TIME_ZONE))),
					interval);

			if (!timeBucket.aggregations().containsKey("by_resource")) {
				continue;
			}

			StringTermsAggregate resourceAgg = timeBucket.aggregations().get("by_resource").sterms();

			for (StringTermsBucket resourceBucket : resourceAgg.buckets().array()) {

				String resource = resourceBucket.key().stringValue();
				double value = 0.0;

				if (resourceBucket.aggregations().containsKey("metric") && resourceBucket.aggregations().get("metric").isMax()) {
					MaxAggregate maxAgg = resourceBucket.aggregations().get("metric").max();
					value = maxAgg.value();
				}

				if (Double.isNaN(value) || Double.isInfinite(value)) {
					value = 0.0;
				}

				Map<String, Object> dataPoint = new HashMap<>();
				dataPoint.put("time_bucket", timeKey);
				dataPoint.put(responseKey, value);

				rawDataByResource.computeIfAbsent(resource, k -> new ArrayList<>()).add(dataPoint);
			}
		}

		return fillMissingBucketsForResponse(rawDataByResource, start, end, interval, responseKey);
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
				// 0.0 is still the correct default for missing buckets when using percentages
				point.putIfAbsent(responseKey, 0.0);
			}

			finalResult.put(podName, filledData);
		}
		return finalResult;
	}

	private Map<String, List<Map<String, Object>>> getApiServerWatchMetrics(String startTimeStr, String endTimeStr,
			String hostName) throws IOException {

		try {
			Instant start = Common.parseInstant(startTimeStr);
			Instant end = Common.parseInstant(endTimeStr);
			Duration duration = Duration.between(start, end);
			String intervalString = Common.getInterval(duration);

			SearchResponse<Void> response = client.search(
					s -> s.index(getIndex()).size(0).query(q -> q.bool(b -> b
							.filter(buildHostFilter(hostName))
							.filter(buildDatasetFilter("kubernetes.apiserver"))
							.filter(f -> f.range(r -> r.date(d -> d.field("@timestamp").gte(start.toString())
									.lte(end.toString()).format("strict_date_optional_time"))))))
							.aggregations("by_time", a -> a
									.dateHistogram(
											dh -> dh.field("@timestamp").fixedInterval(t -> t.time(intervalString))
													.timeZone(Common.TIME_ZONE).minDocCount(0))
									.aggregations("by_kind", ak -> ak
											.terms(t -> t.field("kubernetes.apiserver.request.resource.keyword").size(10000)
													.order(NamedValue.of("_key", SortOrder.Asc)))
											.aggregations("bytes_sum", m -> m.max(
													mx -> mx.field("kubernetes.apiserver.watch.events.size.bytes.sum")))
											.aggregations("bytes_count",
													m -> m.max(mx -> mx.field(
															"kubernetes.apiserver.watch.events.size.bytes.count"))))),
					Void.class);

			return processApiServerWatchResponse(response, start, end, intervalString);

		} catch (Exception e) {
			logger.error("Error fetching API server watch metrics: {}", e.getMessage(), e);
			throw new IOException("Error fetching API server watch metrics: " + e.getMessage(), e);
		}
	}

	private Map<String, List<Map<String, Object>>> processApiServerWatchResponse(SearchResponse<Void> response,
			Instant start, Instant end, String interval) {

		Map<String, List<Map<String, Object>>> rawDataByKind = new HashMap<>();

		if (response == null || response.aggregations() == null || !response.aggregations().containsKey("by_time")) {
			return rawDataByKind;
		}

		DateHistogramAggregate timeAgg = response.aggregations().get("by_time").dateHistogram();

		for (DateHistogramBucket timeBucket : timeAgg.buckets().array()) {

			String timeKey = Common.formatTime(Common.dateTimeFormatter.format(
					ZonedDateTime.ofInstant(Instant.ofEpochMilli(timeBucket.key()), ZoneId.of(Common.TIME_ZONE))),
					interval);

			if (!timeBucket.aggregations().containsKey("by_kind")) {
				continue;
			}

			StringTermsAggregate kindAgg = timeBucket.aggregations().get("by_kind").sterms();

			for (StringTermsBucket kindBucket : kindAgg.buckets().array()) {

				String kind = kindBucket.key().stringValue();

				double bytesSum = 0.0;
				double bytesCount = 0.0;

				if (kindBucket.aggregations().containsKey("bytes_sum") && kindBucket.aggregations().get("bytes_sum").isMax()) {
					bytesSum = kindBucket.aggregations().get("bytes_sum").max().value();
				}
				if (kindBucket.aggregations().containsKey("bytes_count") && kindBucket.aggregations().get("bytes_count").isMax()) {
					bytesCount = kindBucket.aggregations().get("bytes_count").max().value();
				}

				if (Double.isNaN(bytesSum) || Double.isInfinite(bytesSum)) {
					bytesSum = 0.0;
				}
				if (Double.isNaN(bytesCount) || Double.isInfinite(bytesCount)) {
					bytesCount = 0.0;
				}

				Map<String, Object> dataPoint = new HashMap<>();
				dataPoint.put("time_bucket", timeKey);
				dataPoint.put("watch_events_bytes_sum", bytesSum);
				dataPoint.put("watch_events_bytes_count", bytesCount);

				rawDataByKind.computeIfAbsent(kind, k -> new ArrayList<>()).add(dataPoint);
			}
		}

		return fillMissingBucketsForWatchResponse(rawDataByKind, start, end, interval);
	}

	private Map<String, List<Map<String, Object>>> fillMissingBucketsForWatchResponse(
			Map<String, List<Map<String, Object>>> rawDataByKind, Instant start, Instant end, String interval) {

		Map<String, List<Map<String, Object>>> finalResult = new HashMap<>();

		for (Map.Entry<String, List<Map<String, Object>>> entry : rawDataByKind.entrySet()) {

			String kind = entry.getKey();
			List<Map<String, Object>> kindData = entry.getValue();

			List<Map<String, Object>> filledData = Common.fillMissingBuckets(kindData, start, end, interval);

			for (Map<String, Object> point : filledData) {
				point.putIfAbsent("watch_events_bytes_sum", 0.0);
				point.putIfAbsent("watch_events_bytes_count", 0.0);
			}

			finalResult.put(kind, filledData);
		}

		return finalResult;
	}

	public Map<String, List<Map<String, Object>>> getApiServerMetricsRaw(String startTimeStr, String endTimeStr, String hostName) throws IOException {

		Instant start = Common.parseInstant(startTimeStr);
		Instant end = Common.parseInstant(endTimeStr);
		Duration duration = Duration.between(start, end);
		String intervalString = Common.getInterval(duration);

		// ---------------- BUILD REQUEST ----------------
		SearchRequest request = SearchRequest.of(s -> s.index(getIndex()).ignoreUnavailable(true).size(0)
				.query(q -> q.bool(b -> b
						.filter(buildHostFilter(hostName))
						.filter(buildDatasetFilter("kubernetes.apiserver"))
						.filter(f -> f
								.range(r -> r.date(d -> d.field("@timestamp").gte(start.toString()).lte(end.toString())
										.format("strict_date_optional_time"))))))

				.aggregations("0", a -> a
						.dateHistogram(dh -> dh.field("@timestamp").fixedInterval(t -> t.time(intervalString))
								.timeZone(Common.TIME_ZONE).minDocCount(0))
						.aggregations("1", ar -> ar
								.terms(t -> t.field("kubernetes.apiserver.request.resource.keyword")
										.size(10000).order(NamedValue.of("_key", SortOrder.Asc)))
								.aggregations("2", m -> m.max(mx -> mx.field("kubernetes.apiserver.request.count"))))));

		SearchResponse<JsonData> response = client.search(request, JsonData.class);

		return processApiServerMetricsRawResponse(response, start, end, intervalString, "request_count");
	}

	private Map<String, List<Map<String, Object>>> processApiServerMetricsRawResponse(
			SearchResponse<JsonData> response, Instant start, Instant end, String interval, String responseKey) {

		Map<String, List<Map<String, Object>>> rawDataByResource = new HashMap<>();

		if (response == null || response.aggregations() == null || !response.aggregations().containsKey("0")) {
			return rawDataByResource;
		}

		DateHistogramAggregate timeAgg = response.aggregations().get("0").dateHistogram();

		for (DateHistogramBucket timeBucket : timeAgg.buckets().array()) {

			String timeKey = Common.formatTime(Common.dateTimeFormatter.format(
					ZonedDateTime.ofInstant(Instant.ofEpochMilli(timeBucket.key()), ZoneId.of(Common.TIME_ZONE))),
					interval);

			if (!timeBucket.aggregations().containsKey("1")) {
				continue;
			}

			StringTermsAggregate resourceAgg = timeBucket.aggregations().get("1").sterms();

			// --- PASS 1: Calculate the Grand Total for this specific time bucket ---
			double totalForBucket = 0.0;
			for (StringTermsBucket resourceBucket : resourceAgg.buckets().array()) {
				if (resourceBucket.aggregations().containsKey("2") && resourceBucket.aggregations().get("2").isMax()) {
					MaxAggregate maxAgg = resourceBucket.aggregations().get("2").max();
					double val = maxAgg.value();
					if (!Double.isNaN(val) && !Double.isInfinite(val)) {
						totalForBucket += val;
					}
				}
			}

			// --- PASS 2: Calculate the Percentage for each resource ---
			for (StringTermsBucket resourceBucket : resourceAgg.buckets().array()) {

				String resource = resourceBucket.key().stringValue();
				double value = 0.0;
				if (resourceBucket.aggregations().containsKey("2") && resourceBucket.aggregations().get("2").isMax()) {
					MaxAggregate maxAgg = resourceBucket.aggregations().get("2").max();
					value = maxAgg.value();
				}

				if (Double.isNaN(value) || Double.isInfinite(value)) {
					value = 0.0;
				}

				// The Kibana Math: (Resource Value / Total Bucket Value) * 100
				double percentage = 0.0;
				if (totalForBucket > 0) {
					percentage = (value / totalForBucket) * 100.0;
					// Round to 2 decimal places to match Kibana UI (e.g. 27.38)
					percentage = BigDecimal.valueOf(percentage)
							.setScale(2, RoundingMode.HALF_UP)
							.doubleValue();
				}

				Map<String, Object> dataPoint = new HashMap<>();
				dataPoint.put("time_bucket", timeKey);
				dataPoint.put(responseKey, percentage); // Store percentage instead of raw count

				rawDataByResource.computeIfAbsent(resource, k -> new ArrayList<>()).add(dataPoint);
			}
		}

		return fillMissingBucketsForResponse(rawDataByResource, start, end, interval, responseKey);
	}

	public List<Map<String, Object>> getApiServerEtcdObjectCount(String startTimeStr, String endTimeStr, String hostName)
			throws IOException {

		Instant start = Common.parseInstant(startTimeStr);
		Instant end = Common.parseInstant(endTimeStr);

		// ---------------- BUILD REQUEST ----------------
		SearchRequest request = SearchRequest.of(s -> s.index(getIndex()).ignoreUnavailable(true).size(0)
				.query(q -> q.bool(b -> b
						.filter(buildHostFilter(hostName))
						.filter(buildDatasetFilter("kubernetes.apiserver"))
						.filter(f -> f
								.range(r -> r.date(d -> d.field("@timestamp").gte(start.toString()).lte(end.toString())
										.format("strict_date_optional_time"))))))

				.aggregations("0", a -> a
						.terms(t -> t.field("kubernetes.apiserver.request.resource.keyword").size(10).shardSize(25)
								.order(List.of(NamedValue.of("1-bucket>1-metric[kubernetes.apiserver.etcd.object.count]", SortOrder.Desc))))
						.aggregations("1-bucket", fb -> fb
								.filter(fq -> fq.exists(e -> e.field("kubernetes.apiserver.etcd.object.count")))
								.aggregations("1-metric", m -> m.topMetrics(tm -> tm
										.metrics(mt -> mt.field("kubernetes.apiserver.etcd.object.count")).size(1)
										.sort(so -> so.field(sf -> sf.field("@timestamp").order(SortOrder.Desc))))))));

		SearchResponse<JsonData> response = client.search(request, JsonData.class);

		List<Map<String, Object>> result = new ArrayList<>();
		if (response.aggregations() != null && response.aggregations().containsKey("0")) {
			StringTermsAggregate termsAgg = response.aggregations().get("0").sterms();
			for (StringTermsBucket bucket : termsAgg.buckets().array()) {
				String name = bucket.key().stringValue();
				double count = 0.0;
				if (bucket.aggregations().containsKey("1-bucket")) {
					co.elastic.clients.elasticsearch._types.aggregations.FilterAggregate filterAgg = bucket.aggregations().get("1-bucket").filter();
					if (filterAgg.aggregations().containsKey("1-metric")) {
						co.elastic.clients.elasticsearch._types.aggregations.TopMetricsAggregate topMetricsAgg = filterAgg.aggregations().get("1-metric").topMetrics();
						if (topMetricsAgg.top() != null && !topMetricsAgg.top().isEmpty()) {
							co.elastic.clients.elasticsearch._types.aggregations.TopMetrics topMetric = topMetricsAgg.top().get(0);
							if (topMetric.metrics() != null && topMetric.metrics().containsKey("kubernetes.apiserver.etcd.object.count")) {
								co.elastic.clients.elasticsearch._types.FieldValue fieldValue = topMetric.metrics().get("kubernetes.apiserver.etcd.object.count");
								if (fieldValue != null) {
									if (fieldValue.isDouble()) {
										count = fieldValue.doubleValue();
									} else if (fieldValue.isLong()) {
										count = fieldValue.longValue();
									}
								}
							}
						}
					}
				}
				Map<String, Object> entry = new HashMap<>();
				entry.put("name", name);
				entry.put("count", count);
				result.add(entry);
			}
		}

		result.sort((a, b) -> Double.compare(((Number) b.getOrDefault("count", 0.0)).doubleValue(),
				((Number) a.getOrDefault("count", 0.0)).doubleValue()));

		return result;
	}

}
