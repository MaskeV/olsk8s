package com.apmosys.aks.Service;

import java.io.IOException;
import java.time.Instant;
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
import co.elastic.clients.elasticsearch._types.aggregations.Aggregate;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregation;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsBucket;
import co.elastic.clients.elasticsearch._types.aggregations.TopHitsAggregate;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import co.elastic.clients.json.JsonData;
import co.elastic.clients.util.NamedValue;
import lombok.RequiredArgsConstructor;

@Service
@RequiredArgsConstructor
public class PVPVCMetricsService {

	private final ElasticsearchClient client;
	private final static Logger log = LoggerFactory.getLogger(PVPVCMetricsService.class);

	@Value("${elasticsearch.metricsindex}")
	private String index;

	public static final String timezone = "Asia/Kolkata";

	public Map<String, Map<String, Object>> getPersistentVolumeSummary(String hostName, String startTimeStr,
			String endTimeStr, List<String> persistentVolumeNames, List<String> persistentVolumeClaimNames) throws IOException {

		try {
			Instant start = Common.parseInstant(startTimeStr);
			Instant end = Common.parseInstant(endTimeStr);

			// 1. Try with .keyword field
			Map<String, Map<String, Object>> result = executePersistentVolumeSummarySearch(hostName, start, end,
					persistentVolumeNames, persistentVolumeClaimNames, "kubernetes.persistentvolume.name.keyword");
			if (result != null && !result.isEmpty()) {
				return result;
			}

			// 2. Fallback to base field
			return executePersistentVolumeSummarySearch(hostName, start, end,
					persistentVolumeNames, persistentVolumeClaimNames, "kubernetes.persistentvolume.name");

		} catch (Exception e) {
			throw new IOException("Failed to fetch persistent volume summary: " + e.getMessage(), e);
		}
	}

	public Map<String, Map<String, Object>> getPersistentVolumeClaimSummary(String hostName, String startTimeStr,
			String endTimeStr, List<String> persistentVolumeClaimNames, List<String> persistentVolumeNames) throws IOException {

		try {
			Instant start = Common.parseInstant(startTimeStr);
			Instant end = Common.parseInstant(endTimeStr);

			// 1. Try with .keyword field
			Map<String, Map<String, Object>> result = executePersistentVolumeClaimSummarySearch(hostName, start, end,
					persistentVolumeClaimNames, persistentVolumeNames, "kubernetes.persistentvolumeclaim.name.keyword");
			if (result != null && !result.isEmpty()) {
				return result;
			}

			// 2. Fallback to base field
			return executePersistentVolumeClaimSummarySearch(hostName, start, end,
					persistentVolumeClaimNames, persistentVolumeNames, "kubernetes.persistentvolumeclaim.name");

		} catch (Exception e) {
			throw new IOException("Failed to fetch persistent volume claim summary: " + e.getMessage(), e);
		}
	}

	private Map<String, Map<String, Object>> executePersistentVolumeSummarySearch(String hostName, Instant start,
			Instant end, List<String> persistentVolumeNames, List<String> persistentVolumeClaimNames, String termField) {

		try {
			SearchResponse<Void> response = client.search(s -> s.index(index).size(0).query(q -> q.bool(b -> {

				// Flexible Host filter
				b.filter(f -> f.bool(hb -> hb
						.should(s1 -> s1.term(t -> t.field("host.hostname.keyword").value(hostName)))
						.should(s2 -> s2.term(t -> t.field("host.hostname").value(hostName)))
						.should(s3 -> s3.term(t -> t.field("host.name.keyword").value(hostName)))
						.should(s4 -> s4.term(t -> t.field("host.name").value(hostName)))
						.should(s5 -> s5.matchPhrase(mp -> mp.field("host.hostname").query(hostName)))
						.should(s6 -> s6.matchPhrase(mp -> mp.field("host.name").query(hostName)))
						.minimumShouldMatch("1")));

				// Dataset filter (PV + PVC)
				b.filter(f -> f.bool(db -> db
						.should(s1 -> s1.matchPhrase(mp -> mp.field("data_stream.dataset").query("kubernetes.state_persistentvolume")))
						.should(s2 -> s2.matchPhrase(mp -> mp.field("data_stream.dataset").query("kubernetes.state_persistentvolumeclaim")))
						.should(s3 -> s3.matchPhrase(mp -> mp.field("event.dataset").query("kubernetes.state_persistentvolume")))
						.should(s4 -> s4.matchPhrase(mp -> mp.field("event.dataset").query("kubernetes.state_persistentvolumeclaim")))
						.should(s5 -> s5.term(t -> t.field("data_stream.dataset").value("kubernetes.state_persistentvolume")))
						.should(s6 -> s6.term(t -> t.field("data_stream.dataset").value("kubernetes.state_persistentvolumeclaim")))
						.should(s7 -> s7.term(t -> t.field("event.dataset").value("kubernetes.state_persistentvolume")))
						.should(s8 -> s8.term(t -> t.field("event.dataset").value("kubernetes.state_persistentvolumeclaim")))
						.should(s9 -> s9.exists(e -> e.field("kubernetes.persistentvolume.name")))
						.should(s10 -> s10.exists(e -> e.field("kubernetes.persistentvolume.phase")))
						.minimumShouldMatch("1")));

				// Time filter
				b.filter(f -> f.range(r -> r.date(d -> d.field("@timestamp").gte(start.toString()).lte(end.toString())
						.format("strict_date_optional_time"))));

				// Optional: Persistent Volume filter
				if (persistentVolumeNames != null && !persistentVolumeNames.isEmpty()) {
					b.filter(f -> f.bool(sb -> {
						for (String name : persistentVolumeNames) {
							if (name != null && !name.isBlank()) {
								sb.should(s1 -> s1.term(t -> t.field("kubernetes.persistentvolume.name.keyword").value(name)));
								sb.should(s2 -> s2.term(t -> t.field("kubernetes.persistentvolume.name").value(name)));
								sb.should(s3 -> s3.matchPhrase(mp -> mp.field("kubernetes.persistentvolume.name.keyword").query(name)));
								sb.should(s4 -> s4.matchPhrase(mp -> mp.field("kubernetes.persistentvolume.name").query(name)));
							}
						}
						sb.minimumShouldMatch("1");
						return sb;
					}));
				}

				// Optional: Persistent Volume Claim filter
				if (persistentVolumeClaimNames != null && !persistentVolumeClaimNames.isEmpty()) {
					b.filter(f -> f.bool(sb -> {
						for (String name : persistentVolumeClaimNames) {
							if (name != null && !name.isBlank()) {
								sb.should(s1 -> s1.term(t -> t.field("kubernetes.persistentvolumeclaim.name.keyword").value(name)));
								sb.should(s2 -> s2.term(t -> t.field("kubernetes.persistentvolumeclaim.name").value(name)));
								sb.should(s3 -> s3.matchPhrase(mp -> mp.field("kubernetes.persistentvolumeclaim.name.keyword").query(name)));
								sb.should(s4 -> s4.matchPhrase(mp -> mp.field("kubernetes.persistentvolumeclaim.name").query(name)));
							}
						}
						sb.minimumShouldMatch("1");
						return sb;
					}));
				}

				return b;
			})).aggregations("persistentvolumes",
					a -> a.terms(t -> t.field(termField).size(10000).shardSize(25)
							.order(List.of(NamedValue.of("_key", SortOrder.Asc))))
							.aggregations("phase", topHitAgg("kubernetes.persistentvolume.phase"))
							.aggregations("capacity", topHitAgg("kubernetes.persistentvolume.capacity.bytes"))
							.aggregations("storage_class", topHitAgg("kubernetes.persistentvolume.storage_class"))),
					Void.class);

			return parsePersistentVolumeSummary(response);

		} catch (Exception e) {
			log.warn("Persistent volume summary query failed for termField {}: {}", termField, e.getMessage());
			return new HashMap<>();
		}
	}

	private Aggregation topHitAgg(String field) {
		return Aggregation.of(a -> a.topHits(th -> th.size(1).fields(f -> f.field(field))
				.sort(s -> s.field(sf -> sf.field("@timestamp").order(SortOrder.Desc)))));
	}

	private Map<String, Map<String, Object>> parsePersistentVolumeSummary(SearchResponse<Void> response) {

		Map<String, Map<String, Object>> result = new HashMap<>();

		if (response == null || response.aggregations() == null || !response.aggregations().containsKey("persistentvolumes")) {
			return result;
		}

		Aggregate aggVal = response.aggregations().get("persistentvolumes");
		if (aggVal == null || !aggVal.isSterms()) {
			return result;
		}

		StringTermsAggregate agg = aggVal.sterms();

		for (StringTermsBucket bucket : agg.buckets().array()) {

			Map<String, Object> pv = new HashMap<>();

			pv.put("phase", extractTopHitValue(bucket, "phase"));
			pv.put("capacity_bytes", extractTopHitValue(bucket, "capacity"));
			pv.put("storage_class", extractTopHitValue(bucket, "storage_class"));

			result.put(bucket.key().stringValue(), pv);
		}

		return result;
	}

	private Object extractTopHitValue(StringTermsBucket bucket, String aggName) {
		try {
			if (bucket == null || bucket.aggregations() == null || !bucket.aggregations().containsKey(aggName)) {
				return null;
			}

			Aggregate aggVal = bucket.aggregations().get(aggName);
			if (aggVal == null || !aggVal.isTopHits()) {
				return null;
			}

			TopHitsAggregate hits = aggVal.topHits();
			if (hits == null || hits.hits() == null || hits.hits().hits().isEmpty()) {
				return null;
			}

			Map<String, JsonData> fields = hits.hits().hits().get(0).fields();
			if (fields == null || fields.isEmpty()) {
				return null;
			}

			JsonData value = fields.values().iterator().next();
			if (value == null) {
				return null;
			}

			Object obj = value.to(Object.class);
			if (obj instanceof List<?> list && !list.isEmpty()) {
				return list.get(0);
			}
			return obj;
		} catch (Exception e) {
			return null;
		}
	}

	private Map<String, Map<String, Object>> executePersistentVolumeClaimSummarySearch(String hostName, Instant start,
			Instant end, List<String> persistentVolumeClaimNames, List<String> persistentVolumeNames, String termField) {

		try {
			SearchResponse<Void> response = client.search(s -> s.index(index).size(0).query(q -> q.bool(b -> {

				// Flexible Host filter
				b.filter(f -> f.bool(hb -> hb
						.should(s1 -> s1.term(t -> t.field("host.hostname.keyword").value(hostName)))
						.should(s2 -> s2.term(t -> t.field("host.hostname").value(hostName)))
						.should(s3 -> s3.term(t -> t.field("host.name.keyword").value(hostName)))
						.should(s4 -> s4.term(t -> t.field("host.name").value(hostName)))
						.should(s5 -> s5.matchPhrase(mp -> mp.field("host.hostname").query(hostName)))
						.should(s6 -> s6.matchPhrase(mp -> mp.field("host.name").query(hostName)))
						.minimumShouldMatch("1")));

				// Dataset filter (PV + PVC)
				b.filter(f -> f.bool(db -> db
						.should(s1 -> s1.matchPhrase(mp -> mp.field("data_stream.dataset").query("kubernetes.state_persistentvolume")))
						.should(s2 -> s2.matchPhrase(mp -> mp.field("data_stream.dataset").query("kubernetes.state_persistentvolumeclaim")))
						.should(s3 -> s3.matchPhrase(mp -> mp.field("event.dataset").query("kubernetes.state_persistentvolume")))
						.should(s4 -> s4.matchPhrase(mp -> mp.field("event.dataset").query("kubernetes.state_persistentvolumeclaim")))
						.should(s5 -> s5.term(t -> t.field("data_stream.dataset").value("kubernetes.state_persistentvolume")))
						.should(s6 -> s6.term(t -> t.field("data_stream.dataset").value("kubernetes.state_persistentvolumeclaim")))
						.should(s7 -> s7.term(t -> t.field("event.dataset").value("kubernetes.state_persistentvolume")))
						.should(s8 -> s8.term(t -> t.field("event.dataset").value("kubernetes.state_persistentvolumeclaim")))
						.should(s9 -> s9.exists(e -> e.field("kubernetes.persistentvolumeclaim.name")))
						.should(s10 -> s10.exists(e -> e.field("kubernetes.persistentvolumeclaim.phase")))
						.minimumShouldMatch("1")));

				// Time filter
				b.filter(f -> f.range(r -> r.date(d -> d.field("@timestamp").gte(start.toString()).lte(end.toString())
						.format("strict_date_optional_time"))));

				// Optional: PVC filter
				if (persistentVolumeClaimNames != null && !persistentVolumeClaimNames.isEmpty()) {
					b.filter(f -> f.bool(sb -> {
						for (String name : persistentVolumeClaimNames) {
							if (name != null && !name.isBlank()) {
								sb.should(s1 -> s1.term(t -> t.field("kubernetes.persistentvolumeclaim.name.keyword").value(name)));
								sb.should(s2 -> s2.term(t -> t.field("kubernetes.persistentvolumeclaim.name").value(name)));
								sb.should(s3 -> s3.matchPhrase(mp -> mp.field("kubernetes.persistentvolumeclaim.name.keyword").query(name)));
								sb.should(s4 -> s4.matchPhrase(mp -> mp.field("kubernetes.persistentvolumeclaim.name").query(name)));
							}
						}
						sb.minimumShouldMatch("1");
						return sb;
					}));
				}

				// Optional: PV filter
				if (persistentVolumeNames != null && !persistentVolumeNames.isEmpty()) {
					b.filter(f -> f.bool(sb -> {
						for (String name : persistentVolumeNames) {
							if (name != null && !name.isBlank()) {
								sb.should(s1 -> s1.term(t -> t.field("kubernetes.persistentvolume.name.keyword").value(name)));
								sb.should(s2 -> s2.term(t -> t.field("kubernetes.persistentvolume.name").value(name)));
								sb.should(s3 -> s3.matchPhrase(mp -> mp.field("kubernetes.persistentvolume.name.keyword").query(name)));
								sb.should(s4 -> s4.matchPhrase(mp -> mp.field("kubernetes.persistentvolume.name").query(name)));
							}
						}
						sb.minimumShouldMatch("1");
						return sb;
					}));
				}

				return b;
			})).aggregations("persistentvolumeclaims", a -> a
					.terms(t -> t.field(termField).size(10000).shardSize(25)
							.order(List.of(NamedValue.of("_key", SortOrder.Asc))))
					.aggregations("phase", topHitAgg("kubernetes.persistentvolumeclaim.phase"))
					.aggregations("volume_name", topHitAgg("kubernetes.persistentvolumeclaim.volume_name"))
					.aggregations("request_storage_bytes",
							topHitAgg("kubernetes.persistentvolumeclaim.request_storage.bytes"))
					.aggregations("access_mode", topHitAgg("kubernetes.persistentvolumeclaim.access_mode"))
					.aggregations("storage_class", topHitAgg("kubernetes.persistentvolumeclaim.storage_class"))),
					Void.class);

			return parsePersistentVolumeClaimSummary(response);

		} catch (Exception e) {
			log.warn("Persistent volume claim summary query failed for termField {}: {}", termField, e.getMessage());
			return new HashMap<>();
		}
	}

	private Map<String, Map<String, Object>> parsePersistentVolumeClaimSummary(SearchResponse<Void> response) {

		Map<String, Map<String, Object>> result = new HashMap<>();

		if (response == null || response.aggregations() == null || !response.aggregations().containsKey("persistentvolumeclaims")) {
			return result;
		}

		Aggregate aggVal = response.aggregations().get("persistentvolumeclaims");
		if (aggVal == null || !aggVal.isSterms()) {
			return result;
		}

		StringTermsAggregate agg = aggVal.sterms();

		for (StringTermsBucket bucket : agg.buckets().array()) {

			Map<String, Object> pvc = new HashMap<>();

			pvc.put("phase", extractTopHitValue(bucket, "phase"));
			pvc.put("volume_name", extractTopHitValue(bucket, "volume_name"));
			pvc.put("request_storage_bytes", extractTopHitValue(bucket, "request_storage_bytes"));
			pvc.put("access_mode", extractTopHitValue(bucket, "access_mode"));
			pvc.put("storage_class", extractTopHitValue(bucket, "storage_class"));

			result.put(bucket.key().stringValue(), pvc);
		}

		return result;
	}

}

