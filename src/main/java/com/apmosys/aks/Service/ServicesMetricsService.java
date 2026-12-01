package com.apmosys.aks.Service;

import java.io.IOException;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import com.apmosys.aks.Utils.Common;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.SortOrder;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregate;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregation;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsBucket;
import co.elastic.clients.elasticsearch._types.aggregations.TopHitsAggregate;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import co.elastic.clients.elasticsearch.core.search.Hit;
import co.elastic.clients.json.JsonData;
import lombok.RequiredArgsConstructor;

@Service
@RequiredArgsConstructor
public class ServicesMetricsService {

	private final ElasticsearchClient client;

	public static final String timezone = "Asia/Kolkata";

	@Value("${elasticsearch.metricsindex}")
	private String index;

	public Map<String, Map<String, Object>> getKubernetesServices(String hostName, String startTimeStr,
			String endTimeStr, String namespace, List<String> serviceNames) throws IOException {

		return fetchKubernetesServices(hostName, startTimeStr, endTimeStr, namespace, serviceNames);
	}

	public Map<String, Object> getUniqueServiceNames(String hostName, String startTimeStr, String endTimeStr)
			throws IOException {

		return fetchUniqueServiceNames(hostName, startTimeStr, endTimeStr);
	}

	private Map<String, Object> fetchUniqueServiceNames(String hostName, String startTimeStr, String endTimeStr)
			throws IOException {

		try {
			Instant start = Common.parseInstant(startTimeStr);
			Instant end = Common.parseInstant(endTimeStr);

			// 1. Try .keyword field first (standard for aggregations, prevents shard failures on text field)
			Map<String, Object> result = fetchUniqueBucketsForField(hostName, start, end,
					"kubernetes.service.name.keyword");

			@SuppressWarnings("unchecked")
			List<Map<String, Object>> buckets = (List<Map<String, Object>>) result.get("buckets");
			if (buckets != null && !buckets.isEmpty()) {
				return result;
			}

			// 2. Fallback to base field if .keyword returned no data
			return fetchUniqueBucketsForField(hostName, start, end, "kubernetes.service.name");

		} catch (Exception e) {
			throw new IOException("Failed to fetch unique service names", e);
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

	private Map<String, Object> parseUniqueServiceResponse(SearchResponse<Void> response) {
		return parseUniqueTermsResponse(response, "unique_terms");
	}

	private static final org.slf4j.Logger log = org.slf4j.LoggerFactory.getLogger(ServicesMetricsService.class);

	private Map<String, Map<String, Object>> fetchKubernetesServices(String hostName, String startTimeStr,
			String endTimeStr, String namespace, List<String> serviceNames) throws IOException {

		try {
			Instant start = Common.parseInstant(startTimeStr);
			Instant end = Common.parseInstant(endTimeStr);

			// 1. Try with .keyword field first (standard for aggregations, prevents shard failures on text field)
			Map<String, Map<String, Object>> result = executeKubernetesServicesSearch(hostName, start, end, namespace,
					serviceNames, "kubernetes.service.name.keyword");

			if (!result.isEmpty()) {
				return result;
			}

			// 2. Fallback to base field if .keyword returned empty
			return executeKubernetesServicesSearch(hostName, start, end, namespace, serviceNames,
					"kubernetes.service.name");

		} catch (Exception e) {
			throw new IOException("Failed to fetch kubernetes services", e);
		}
	}

	private Map<String, Map<String, Object>> executeKubernetesServicesSearch(String hostName, Instant start,
			Instant end, String namespace, List<String> serviceNames, String termField) {

		try {
			SearchResponse<Void> response = client.search(s -> s.index(index).size(0).query(q -> q.bool(b -> {

				// Host filter: check both host.hostname and host.name (.keyword and plain)
				b.filter(f -> f.bool(hb -> hb
						.should(s1 -> s1.term(t -> t.field("host.hostname.keyword").value(hostName)))
						.should(s2 -> s2.term(t -> t.field("host.hostname").value(hostName)))
						.should(s3 -> s3.term(t -> t.field("host.name.keyword").value(hostName)))
						.should(s4 -> s4.term(t -> t.field("host.name").value(hostName)))
						.minimumShouldMatch("1")));

				// Dataset filter: flexible for data_stream.dataset, event.dataset, or service name presence
				b.filter(f -> f.bool(db -> db
						.should(s1 -> s1.matchPhrase(mp -> mp.field("data_stream.dataset").query("kubernetes.state_service")))
						.should(s2 -> s2.matchPhrase(mp -> mp.field("event.dataset").query("kubernetes.state_service")))
						.should(s3 -> s3.term(t -> t.field("data_stream.dataset").value("kubernetes.state_service")))
						.should(s4 -> s4.term(t -> t.field("event.dataset").value("kubernetes.state_service")))
						.should(s5 -> s5.exists(e -> e.field("kubernetes.service.name.keyword")))
						.should(s6 -> s6.exists(e -> e.field("kubernetes.service.name")))
						.minimumShouldMatch("1")));

				b.filter(f -> f.range(r -> r.date(d -> d.field("@timestamp").gte(start.toString()).lte(end.toString())
						.format("strict_date_optional_time"))));

				// Optional: Namespace filter
				if (namespace != null && !namespace.isBlank()) {
					b.filter(f -> f.matchPhrase(mp -> mp.field("kubernetes.namespace").query(namespace)));
				}

				// Optional: Service Name filter
				if (serviceNames != null && !serviceNames.isEmpty()) {
					b.filter(f -> f.bool(sb -> {
						for (String name : serviceNames) {
							if (name != null && !name.isBlank()) {
								sb.should(s2 -> s2.matchPhrase(mp -> mp.field("kubernetes.service.name.keyword").query(name)));
								sb.should(s2 -> s2.matchPhrase(mp -> mp.field("kubernetes.service.name").query(name)));
							}
						}
						sb.minimumShouldMatch("1");
						return sb;
					}));
				}

				return b;
			})).aggregations("services",
					a -> a.terms(t -> t.field(termField).size(10000))
							.aggregations("namespace", buildTopHitsAgg("kubernetes.namespace"))
							.aggregations("type", buildTopHitsAgg("kubernetes.service.type"))
							.aggregations("cluster_ip", buildTopHitsAgg("kubernetes.service.cluster_ip"))
							.aggregations("ingress_ip", buildTopHitsAgg("kubernetes.service.ingress_ip"))
							.aggregations("created_at", buildTopHitsAgg("kubernetes.service.created"))),
					Void.class);

			return parseKubernetesServicesResponse(response);

		} catch (Exception e) {
			log.error("Error executing kubernetes services search for termField {}: {}", termField, e.getMessage(), e);
			return Collections.emptyMap();
		}
	}

	private Aggregation buildTopHitsAgg(String field) {
		return Aggregation.of(a -> a.topHits(th -> th.size(1).source(src -> src.fetch(false))
				.fields(f -> f.field(field)).sort(s -> s.field(sf -> sf.field("@timestamp").order(SortOrder.Desc)))));
	}

	private Map<String, Map<String, Object>> parseKubernetesServicesResponse(SearchResponse<Void> response) {
		Map<String, Map<String, Object>> result = new HashMap<>();

		if (response != null && response.aggregations() != null && response.aggregations().containsKey("services")) {
			Aggregate agg = response.aggregations().get("services");
			if (agg != null && agg.isSterms()) {
				for (StringTermsBucket bucket : agg.sterms().buckets().array()) {
					Map<String, Object> service = new HashMap<>();
					service.put("namespace", extractTopHitField(bucket, "namespace"));
					service.put("service_type", extractTopHitField(bucket, "type"));
					service.put("cluster_ip", extractTopHitField(bucket, "cluster_ip"));
					service.put("ingress_ip", extractTopHitField(bucket, "ingress_ip"));
					Object createdUtc = extractTopHitField(bucket, "created_at");
					service.put("created_at", convertUtcToIst(createdUtc));
					result.put(bucket.key().stringValue(), service);
				}
			}
		}

		return result;
	}

	private Object extractTopHitField(StringTermsBucket bucket, String aggName) {
		try {
			if (bucket != null && bucket.aggregations() != null && bucket.aggregations().containsKey(aggName)) {
				Aggregate agg = bucket.aggregations().get(aggName);
				if (agg != null && agg.isTopHits()) {
					TopHitsAggregate topHits = agg.topHits();
					if (topHits != null && topHits.hits() != null && !topHits.hits().hits().isEmpty()) {
						Hit<?> hit = topHits.hits().hits().get(0);
						if (hit.fields() != null && !hit.fields().isEmpty()) {
							JsonData jsonData = hit.fields().values().iterator().next();
							if (jsonData != null) {
								return jsonData.to(Object.class);
							}
						}
					}
				}
			}
		} catch (Exception e) {
			log.warn("Failed to extract top hit field {}: {}", aggName, e.getMessage());
		}
		return null;
	}

	private static final DateTimeFormatter IST_DATE_TIME_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

	private String convertUtcToIst(Object utcValue) {
		if (utcValue == null) {
			return null;
		}

		try {
			String utcTime;

			if (utcValue instanceof List<?>) {
				List<?> list = (List<?>) utcValue;
				if (list.isEmpty()) {
					return null;
				}
				utcTime = list.get(0).toString();
			} else {
				utcTime = utcValue.toString();
			}

			return Instant.parse(utcTime).atZone(ZoneId.of(timezone)) // Asia/Kolkata
					.format(IST_DATE_TIME_FORMAT); // ✅ date + time only

		} catch (Exception e) {
			return null;
		}
	}

}
