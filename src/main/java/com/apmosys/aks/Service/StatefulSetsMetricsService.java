package com.apmosys.aks.Service;

import java.io.IOException;
import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import com.apmosys.aks.Utils.Common;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.FieldValue;
import co.elastic.clients.elasticsearch._types.SortOrder;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregate;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregation;
import co.elastic.clients.elasticsearch._types.aggregations.FilterAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsBucket;
import co.elastic.clients.elasticsearch._types.aggregations.TopMetricsAggregate;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import co.elastic.clients.util.NamedValue;
import lombok.RequiredArgsConstructor;

@Service
@RequiredArgsConstructor
public class StatefulSetsMetricsService {

	private final ElasticsearchClient client;

	@Value("${elasticsearch.metricsindex}")
	private String index;

	public static final String timezone = "Asia/Kolkata";

	public Map<String, Map<String, Object>> getStatefulSetObservedReplicas(String hostName, String startTimeStr,
			String endTimeStr, String namespace, List<String> statefulSetNames) throws IOException {

		return fetchStatefulSetObservedReplicas(hostName, startTimeStr, endTimeStr, namespace, statefulSetNames);
	}

	public Map<String, Map<String, Object>> getStatefulSetDesiredReplicas(String hostName, String startTimeStr,
			String endTimeStr, String namespace, List<String> statefulSetNames) throws IOException {

		return fetchStatefulSetDesiredReplicas(hostName, startTimeStr, endTimeStr, namespace, statefulSetNames);
	}

	public Map<String, Map<String, Object>> getStatefulSetReadyReplicas(String hostName, String startTimeStr,
			String endTimeStr, String namespace, List<String> statefulSetNames) throws IOException {

		return fetchStatefulSetReadyReplicas(hostName, startTimeStr, endTimeStr, namespace, statefulSetNames);
	}

	public Map<String, Map<String, Object>> getStatefulSetObservedGeneration(String hostName, String startTimeStr,
			String endTimeStr, String namespace, List<String> statefulSetNames) throws IOException {

		return fetchStatefulSetObservedGeneration(hostName, startTimeStr, endTimeStr, namespace, statefulSetNames);
	}

	public Map<String, Map<String, Object>> getStatefulSetDesiredGeneration(String hostName, String startTimeStr,
			String endTimeStr, String namespace, List<String> statefulSetNames) throws IOException {

		return fetchStatefulSetDesiredGeneration(hostName, startTimeStr, endTimeStr, namespace, statefulSetNames);
	}

	public Map<String, Map<String, Object>> getStatefulSetReplicaSummary(String hostName, String startTimeStr,
			String endTimeStr, String namespace, List<String> statefulSetNames) throws IOException {

		return fetchStatefulSetReplicaSummary(hostName, startTimeStr, endTimeStr, namespace, statefulSetNames);
	}

	public Map<String, Object> getUniqueStatefulSetNames(String hostName, String startTimeStr, String endTimeStr)
			throws IOException {

		return fetchUniqueStatefulSetNames(hostName, startTimeStr, endTimeStr);
	}

	private Map<String, Object> fetchUniqueStatefulSetNames(String hostName, String startTimeStr, String endTimeStr)
			throws IOException {

		try {
			Instant start = Common.parseInstant(startTimeStr);
			Instant end = Common.parseInstant(endTimeStr);

			// 1. Try .keyword field first (standard for aggregations, prevents shard failures on text field)
			Map<String, Object> result = fetchUniqueBucketsForField(hostName, start, end,
					"kubernetes.statefulset.name.keyword");

			@SuppressWarnings("unchecked")
			List<Map<String, Object>> buckets = (List<Map<String, Object>>) result.get("buckets");
			if (buckets != null && !buckets.isEmpty()) {
				return result;
			}

			// 2. Fallback to base field if .keyword returned no data
			return fetchUniqueBucketsForField(hostName, start, end, "kubernetes.statefulset.name");

		} catch (Exception e) {
			throw new IOException("Failed to fetch unique statefulset names", e);
		}
	}

	private Map<String, Object> fetchUniqueBucketsForField(String hostName, Instant start, Instant end, String field) {
		try {
			SearchResponse<Void> response = client.search(s -> s.index(index).size(0).query(q -> q.bool(b -> {

				b.filter(f -> f.range(r -> r.date(d -> d.field("@timestamp").gte(start.toString()).lte(end.toString())
						.format("strict_date_optional_time"))));

				b.filter(f -> f.bool(hb -> hb
						.should(s1 -> s1.term(t -> t.field("host.hostname.keyword").value(hostName)))
						.should(s2 -> s2.term(t -> t.field("host.hostname").value(hostName)))
						.should(s3 -> s3.term(t -> t.field("host.name.keyword").value(hostName)))
						.should(s4 -> s4.term(t -> t.field("host.name").value(hostName)))
						.minimumShouldMatch("1")));

				return b;
			})).aggregations("unique_terms", a -> a.terms(t -> t.field(field).size(10000))), Void.class);

			return parseUniqueTermsResponse(response, "unique_terms");
		} catch (Exception e) {
			Map<String, Object> empty = new HashMap<>();
			empty.put("buckets", new java.util.ArrayList<Map<String, Object>>());
			return empty;
		}
	}

	private Map<String, Object> parseUniqueTermsResponse(SearchResponse<Void> response, String aggName) {
		Map<String, Object> result = new HashMap<>();
		java.util.List<Map<String, Object>> buckets = new java.util.ArrayList<>();

		if (response != null && response.aggregations() != null && response.aggregations().containsKey(aggName)) {
			Aggregate agg = response.aggregations().get(aggName);
			if (agg != null && agg.isSterms()) {
				for (StringTermsBucket bucket : agg.sterms().buckets().array()) {
					Map<String, Object> item = new HashMap<>();
					item.put("key", bucket.key().stringValue());
					item.put("doc_count", bucket.docCount());
					buckets.add(item);
				}
			}
		}

		result.put("buckets", buckets);
		return result;
	}

	private Map<String, Object> parseUniqueStatefulSetResponse(SearchResponse<Void> response) {
		return parseUniqueTermsResponse(response, "unique_terms");
	}

	private static final org.slf4j.Logger log = org.slf4j.LoggerFactory.getLogger(StatefulSetsMetricsService.class);

	private Map<String, Map<String, Object>> fetchStatefulSetObservedReplicas(String hostName, String startTimeStr,
			String endTimeStr, String namespace, List<String> statefulSetNames) throws IOException {

		return fetchSingleMetricStatefulSet(hostName, startTimeStr, endTimeStr, namespace, statefulSetNames,
				"observed_replicas", "kubernetes.statefulset.replicas.observed");
	}

	private Map<String, Map<String, Object>> fetchStatefulSetDesiredReplicas(String hostName, String startTimeStr,
			String endTimeStr, String namespace, List<String> statefulSetNames) throws IOException {

		return fetchSingleMetricStatefulSet(hostName, startTimeStr, endTimeStr, namespace, statefulSetNames,
				"desired_replicas", "kubernetes.statefulset.replicas.desired");
	}

	private Map<String, Map<String, Object>> fetchStatefulSetReadyReplicas(String hostName, String startTimeStr,
			String endTimeStr, String namespace, List<String> statefulSetNames) throws IOException {

		return fetchSingleMetricStatefulSet(hostName, startTimeStr, endTimeStr, namespace, statefulSetNames,
				"ready_replicas", "kubernetes.statefulset.replicas.ready");
	}

	private Map<String, Map<String, Object>> fetchStatefulSetObservedGeneration(String hostName, String startTimeStr,
			String endTimeStr, String namespace, List<String> statefulSetNames) throws IOException {

		return fetchSingleMetricStatefulSet(hostName, startTimeStr, endTimeStr, namespace, statefulSetNames,
				"observed_generation", "kubernetes.statefulset.generation.observed");
	}

	private Map<String, Map<String, Object>> fetchStatefulSetDesiredGeneration(String hostName, String startTimeStr,
			String endTimeStr, String namespace, List<String> statefulSetNames) throws IOException {

		return fetchSingleMetricStatefulSet(hostName, startTimeStr, endTimeStr, namespace, statefulSetNames,
				"desired_generation", "kubernetes.statefulset.generation.desired");
	}

	private Map<String, Map<String, Object>> fetchSingleMetricStatefulSet(String hostName, String startTimeStr,
			String endTimeStr, String namespace, List<String> statefulSetNames, String metricKey, String metricField)
			throws IOException {

		try {
			Instant start = Common.parseInstant(startTimeStr);
			Instant end = Common.parseInstant(endTimeStr);

			// 1. Try with .keyword field first (standard for aggregations, prevents shard failures on text field)
			Map<String, Map<String, Object>> result = executeSingleMetricSearch(hostName, start, end, namespace,
					statefulSetNames, "kubernetes.statefulset.name.keyword", metricKey, metricField);

			if (!result.isEmpty()) {
				return result;
			}

			// 2. Fallback to base field if .keyword returned empty
			return executeSingleMetricSearch(hostName, start, end, namespace, statefulSetNames,
					"kubernetes.statefulset.name", metricKey, metricField);

		} catch (Exception e) {
			throw new IOException("Failed to fetch statefulset " + metricKey, e);
		}
	}

	private Map<String, Map<String, Object>> executeSingleMetricSearch(String hostName, Instant start, Instant end,
			String namespace, List<String> statefulSetNames, String termField, String metricKey, String metricField) {

		try {
			SearchResponse<Void> response = client.search(s -> s.index(index).size(0).query(q -> q.bool(b -> {

				// Host filter: check both host.hostname and host.name (.keyword and plain)
				b.filter(f -> f.bool(hb -> hb
						.should(s1 -> s1.term(t -> t.field("host.hostname.keyword").value(hostName)))
						.should(s2 -> s2.term(t -> t.field("host.hostname").value(hostName)))
						.should(s3 -> s3.term(t -> t.field("host.name.keyword").value(hostName)))
						.should(s4 -> s4.term(t -> t.field("host.name").value(hostName)))
						.minimumShouldMatch("1")));

				// Dataset filter: flexible for data_stream.dataset, event.dataset, or metric existence
				b.filter(f -> f.bool(db -> db
						.should(s1 -> s1.matchPhrase(mp -> mp.field("data_stream.dataset").query("kubernetes.state_statefulset")))
						.should(s2 -> s2.matchPhrase(mp -> mp.field("event.dataset").query("kubernetes.state_statefulset")))
						.should(s3 -> s3.term(t -> t.field("data_stream.dataset").value("kubernetes.state_statefulset")))
						.should(s4 -> s4.term(t -> t.field("event.dataset").value("kubernetes.state_statefulset")))
						.should(s5 -> s5.exists(e -> e.field(metricField)))
						.minimumShouldMatch("1")));

				b.filter(f -> f.range(r -> r.date(d -> d.field("@timestamp").gte(start.toString()).lte(end.toString())
						.format("strict_date_optional_time"))));

				// Optional: Namespace filter
				if (namespace != null && !namespace.isBlank()) {
					b.filter(f -> f.matchPhrase(mp -> mp.field("kubernetes.namespace").query(namespace)));
				}

				// Optional: StatefulSet filter
				if (statefulSetNames != null && !statefulSetNames.isEmpty()) {
					b.filter(f -> f.bool(sb -> {
						for (String name : statefulSetNames) {
							if (name != null && !name.isBlank()) {
								sb.should(s2 -> s2.matchPhrase(mp -> mp.field("kubernetes.statefulset.name.keyword").query(name)));
								sb.should(s2 -> s2.matchPhrase(mp -> mp.field("kubernetes.statefulset.name").query(name)));
							}
						}
						sb.minimumShouldMatch("1");
						return sb;
					}));
				}

				return b;
			})).aggregations("statefulsets",
					a -> a.terms(t -> t.field(termField).size(10_000)
							.order(List.of(NamedValue.of("_count", SortOrder.Desc))))
							.aggregations(metricKey, buildTopMetricAgg(metricField))),
					Void.class);

			return parseSingleMetricResponse(response, metricKey);

		} catch (Exception e) {
			log.error("Error executing single metric search for statefulset termField {} and metric {}: {}", termField, metricKey, e.getMessage(), e);
			return Collections.emptyMap();
		}
	}

	private Aggregation buildTopMetricAgg(String field) {
		return Aggregation.of(a -> a.filter(f -> f.bool(b -> b.filter(ff -> ff.exists(e -> e.field(field)))))
				.aggregations("metric", m -> m.topMetrics(tm -> tm.metrics(mt -> mt.field(field)).size(1)
						.sort(s -> s.field(sf -> sf.field("@timestamp").order(SortOrder.Desc))))));
	}

	private Map<String, Map<String, Object>> parseSingleMetricResponse(SearchResponse<Void> response, String metricKey) {
		Map<String, Map<String, Object>> result = new HashMap<>();

		if (response != null && response.aggregations() != null && response.aggregations().containsKey("statefulsets")) {
			Aggregate agg = response.aggregations().get("statefulsets");
			if (agg != null && agg.isSterms()) {
				for (StringTermsBucket bucket : agg.sterms().buckets().array()) {
					Map<String, Object> statefulSet = new HashMap<>();
					long val = extractLongMetric(bucket, metricKey);
					statefulSet.put(metricKey, val);
					result.put(bucket.key().stringValue(), statefulSet);
				}
			}
		}

		return result;
	}

	private long extractLongMetric(StringTermsBucket bucket, String aggName) {
		try {
			if (bucket != null && bucket.aggregations() != null && bucket.aggregations().containsKey(aggName)) {
				Aggregate agg = bucket.aggregations().get(aggName);
				if (agg != null && agg.isFilter()) {
					FilterAggregate filterAgg = agg.filter();
					if (filterAgg != null && filterAgg.aggregations() != null && filterAgg.aggregations().containsKey("metric")) {
						Aggregate metricAgg = filterAgg.aggregations().get("metric");
						if (metricAgg != null && metricAgg.isTopMetrics()) {
							TopMetricsAggregate topMetrics = metricAgg.topMetrics();
							if (topMetrics != null && topMetrics.top() != null && !topMetrics.top().isEmpty()) {
								Map<String, FieldValue> metrics = topMetrics.top().get(0).metrics();
								if (metrics != null && !metrics.isEmpty()) {
									FieldValue value = metrics.values().iterator().next();
									if (value != null) {
										if (value.isLong()) {
											return value.longValue();
										}
										if (value.isDouble()) {
											return (long) value.doubleValue();
										}
									}
								}
							}
						}
					}
				}
			}
		} catch (Exception e) {
			log.warn("Failed to extract metric {} from statefulset bucket: {}", aggName, e.getMessage());
		}
		return 0L;
	}

	private Map<String, Map<String, Object>> fetchStatefulSetReplicaSummary(String hostName, String startTimeStr,
			String endTimeStr, String namespace, List<String> statefulSetNames) throws IOException {

		try {
			Instant start = Common.parseInstant(startTimeStr);
			Instant end = Common.parseInstant(endTimeStr);

			Map<String, Map<String, Object>> result = executeStatefulSetReplicaSummary(hostName, start, end, namespace,
					statefulSetNames, "kubernetes.statefulset.name.keyword");

			if (!result.isEmpty()) {
				return result;
			}

			return executeStatefulSetReplicaSummary(hostName, start, end, namespace, statefulSetNames,
					"kubernetes.statefulset.name");

		} catch (Exception e) {
			throw new IOException("Failed to fetch statefulset replica summary", e);
		}
	}

	private Map<String, Map<String, Object>> executeStatefulSetReplicaSummary(String hostName, Instant start,
			Instant end, String namespace, List<String> statefulSetNames, String termField) {

		try {
			SearchResponse<Void> response = client.search(s -> s.index(index).size(0).query(q -> q.bool(b -> {

				b.filter(f -> f.bool(hb -> hb
						.should(s1 -> s1.term(t -> t.field("host.hostname.keyword").value(hostName)))
						.should(s2 -> s2.term(t -> t.field("host.hostname").value(hostName)))
						.should(s3 -> s3.term(t -> t.field("host.name.keyword").value(hostName)))
						.should(s4 -> s4.term(t -> t.field("host.name").value(hostName)))
						.minimumShouldMatch("1")));

				// Dataset filter: flexible for data_stream.dataset, event.dataset, or metric existence
				b.filter(f -> f.bool(db -> db
						.should(s1 -> s1.matchPhrase(mp -> mp.field("data_stream.dataset").query("kubernetes.state_statefulset")))
						.should(s2 -> s2.matchPhrase(mp -> mp.field("event.dataset").query("kubernetes.state_statefulset")))
						.should(s3 -> s3.term(t -> t.field("data_stream.dataset").value("kubernetes.state_statefulset")))
						.should(s4 -> s4.term(t -> t.field("event.dataset").value("kubernetes.state_statefulset")))
						.should(s5 -> s5.exists(e -> e.field("kubernetes.statefulset.replicas.desired")))
						.minimumShouldMatch("1")));

				b.filter(f -> f.range(r -> r.date(d -> d.field("@timestamp").gte(start.toString()).lte(end.toString())
						.format("strict_date_optional_time"))));

				if (namespace != null && !namespace.isBlank()) {
					b.filter(f -> f.matchPhrase(mp -> mp.field("kubernetes.namespace").query(namespace)));
				}

				if (statefulSetNames != null && !statefulSetNames.isEmpty()) {
					b.filter(f -> f.bool(sb -> {
						for (String name : statefulSetNames) {
							if (name != null && !name.isBlank()) {
								sb.should(s2 -> s2.matchPhrase(mp -> mp.field("kubernetes.statefulset.name.keyword").query(name)));
								sb.should(s2 -> s2.matchPhrase(mp -> mp.field("kubernetes.statefulset.name").query(name)));
							}
						}
						sb.minimumShouldMatch("1");
						return sb;
					}));
				}

				return b;
			})).aggregations("statefulsets", a -> a.terms(t -> t.field(termField).size(10000)
					.order(List.of(NamedValue.of("desired_sort", SortOrder.Desc))))
					.aggregations("desired_sort", m -> m.max(mx -> mx.field("kubernetes.statefulset.replicas.desired")))
					.aggregations("desired", buildTopMetricAgg("kubernetes.statefulset.replicas.desired"))
					.aggregations("ready", buildTopMetricAgg("kubernetes.statefulset.replicas.ready"))), Void.class);

			return parseStatefulSetReplicaSummary(response);

		} catch (Exception e) {
			log.error("Error executing statefulset replica summary search for termField {}: {}", termField, e.getMessage(), e);
			return Collections.emptyMap();
		}
	}

	private Map<String, Map<String, Object>> parseStatefulSetReplicaSummary(SearchResponse<Void> response) {
		Map<String, Map<String, Object>> result = new HashMap<>();

		if (response != null && response.aggregations() != null && response.aggregations().containsKey("statefulsets")) {
			Aggregate agg = response.aggregations().get("statefulsets");
			if (agg != null && agg.isSterms()) {
				for (StringTermsBucket bucket : agg.sterms().buckets().array()) {
					Map<String, Object> statefulSet = new HashMap<>();
					statefulSet.put("desired_replicas", extractLongMetric(bucket, "desired"));
					statefulSet.put("ready_replicas", extractLongMetric(bucket, "ready"));
					result.put(bucket.key().stringValue(), statefulSet);
				}
			}
		}

		return result;
	}

}
