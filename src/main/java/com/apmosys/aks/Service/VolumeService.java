package com.apmosys.aks.Service;

import java.io.IOException;
import java.time.Instant;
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
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsBucket;
import co.elastic.clients.elasticsearch._types.aggregations.TopHitsAggregate;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import lombok.RequiredArgsConstructor;

@Service
@RequiredArgsConstructor
public class VolumeService {

	private final ElasticsearchClient client;
	private final static Logger logger = LoggerFactory.getLogger(VolumeService.class);

	public List<Map<String, Object>> getVolumeUsagePerPod(String hostName, String startTimeStr, String endTimeStr,
			String namespace, List<String> podNames, List<String> volumeNames) throws IOException {

		try {
			Instant start = Common.parseInstant(startTimeStr);
			Instant end = Common.parseInstant(endTimeStr);

			// 1. Try with .keyword fields
			List<Map<String, Object>> result = executeVolumeUsageSearch(hostName, start, end, namespace, podNames, volumeNames,
					"kubernetes.pod.name.keyword", "kubernetes.volume.name.keyword");
			if (result != null && !result.isEmpty()) {
				return result;
			}

			// 2. Try with pod.keyword and volume plain
			result = executeVolumeUsageSearch(hostName, start, end, namespace, podNames, volumeNames,
					"kubernetes.pod.name.keyword", "kubernetes.volume.name");
			if (result != null && !result.isEmpty()) {
				return result;
			}

			// 3. Fallback to base fields
			return executeVolumeUsageSearch(hostName, start, end, namespace, podNames, volumeNames,
					"kubernetes.pod.name", "kubernetes.volume.name");

		} catch (Exception e) {
			throw new IOException("Error fetching volume usage per pod: " + e.getMessage(), e);
		}
	}

	private List<Map<String, Object>> executeVolumeUsageSearch(String hostName, Instant start, Instant end,
			String namespace, List<String> podNames, List<String> volumeNames, String podField, String volumeField) {
		try {
			SearchResponse<Void> response = client.search(s -> s.index("metrics-*").size(0).query(q -> q.bool(b -> {

				// Flexible Host filter
				b.filter(f -> f.bool(hb -> hb
						.should(s1 -> s1.term(t -> t.field("host.hostname.keyword").value(hostName)))
						.should(s2 -> s2.term(t -> t.field("host.hostname").value(hostName)))
						.should(s3 -> s3.term(t -> t.field("host.name.keyword").value(hostName)))
						.should(s4 -> s4.term(t -> t.field("host.name").value(hostName)))
						.should(s5 -> s5.matchPhrase(mp -> mp.field("host.hostname").query(hostName)))
						.should(s6 -> s6.matchPhrase(mp -> mp.field("host.name").query(hostName)))
						.minimumShouldMatch("1")));

				// Flexible Dataset filter
				b.filter(f -> f.bool(db -> db
						.should(s1 -> s1.matchPhrase(mp -> mp.field("data_stream.dataset").query("kubernetes.volume")))
						.should(s2 -> s2.matchPhrase(mp -> mp.field("event.dataset").query("kubernetes.volume")))
						.should(s3 -> s3.term(t -> t.field("data_stream.dataset").value("kubernetes.volume")))
						.should(s4 -> s4.term(t -> t.field("event.dataset").value("kubernetes.volume")))
						.should(s5 -> s5.exists(e -> e.field("kubernetes.volume.fs.used.bytes")))
						.should(s6 -> s6.exists(e -> e.field("kubernetes.volume.name")))
						.minimumShouldMatch("1")));

				b.filter(f -> f.range(r -> r.date(d -> d.field("@timestamp").gte(start.toString()).lte(end.toString())
						.format("strict_date_optional_time"))));

				if (namespace != null && !namespace.isBlank()) {
					b.filter(f -> f.bool(nb -> nb
							.should(s1 -> s1.term(t -> t.field("kubernetes.namespace.keyword").value(namespace)))
							.should(s2 -> s2.term(t -> t.field("kubernetes.namespace").value(namespace)))
							.should(s3 -> s3.matchPhrase(mp -> mp.field("kubernetes.namespace").query(namespace)))
							.minimumShouldMatch("1")));
				}

				if (podNames != null && !podNames.isEmpty()) {
					b.filter(f -> f.bool(sb -> {
						for (String name : podNames) {
							if (name != null && !name.isBlank()) {
								sb.should(s1 -> s1.term(t -> t.field("kubernetes.pod.name.keyword").value(name)));
								sb.should(s2 -> s2.term(t -> t.field("kubernetes.pod.name").value(name)));
								sb.should(s3 -> s3.matchPhrase(mp -> mp.field("kubernetes.pod.name.keyword").query(name)));
								sb.should(s4 -> s4.matchPhrase(mp -> mp.field("kubernetes.pod.name").query(name)));
							}
						}
						sb.minimumShouldMatch("1");
						return sb;
					}));
				}

				if (volumeNames != null && !volumeNames.isEmpty()) {
					b.filter(f -> f.bool(sb -> {
						for (String name : volumeNames) {
							if (name != null && !name.isBlank()) {
								sb.should(s1 -> s1.term(t -> t.field("kubernetes.volume.name.keyword").value(name)));
								sb.should(s2 -> s2.term(t -> t.field("kubernetes.volume.name").value(name)));
								sb.should(s3 -> s3.matchPhrase(mp -> mp.field("kubernetes.volume.name.keyword").query(name)));
								sb.should(s4 -> s4.matchPhrase(mp -> mp.field("kubernetes.volume.name").query(name)));
							}
						}
						sb.minimumShouldMatch("1");
						return sb;
					}));
				}

				return b;
			}))
					.aggregations("pods", a -> a
							.terms(t -> t.field(podField).size(50)
									.order(List.of(co.elastic.clients.util.NamedValue.of("_count", SortOrder.Desc))))
							.aggregations(
									"volumes", a2 -> a2
											.terms(t -> t.field(volumeField).size(50)
													.order(List.of(co.elastic.clients.util.NamedValue.of("_count",
															SortOrder.Desc))))
											.aggregations("avg_used_pct",
													a3 -> a3.avg(avg -> avg.field("kubernetes.volume.fs.used.pct")))
											.aggregations("avg_used_bytes",
													a3 -> a3.avg(avg -> avg.field("kubernetes.volume.fs.used.bytes")))
											.aggregations("avg_capacity_bytes",
													a3 -> a3.avg(
															avg -> avg.field("kubernetes.volume.fs.capacity.bytes"))))),
					Void.class);

			return processVolumeUsageResponse(response);

		} catch (Exception e) {
			logger.warn("Volume usage search failed for podField {} and volumeField {}: {}", podField, volumeField, e.getMessage());
			return new ArrayList<>();
		}
	}

	private List<Map<String, Object>> processVolumeUsageResponse(SearchResponse<Void> response) {
		List<Map<String, Object>> result = new ArrayList<>();

		if (response == null || response.aggregations() == null || !response.aggregations().containsKey("pods")) {
			return result;
		}

		Aggregate podsAggVal = response.aggregations().get("pods");
		if (podsAggVal == null || !podsAggVal.isSterms()) {
			return result;
		}
		StringTermsAggregate podsAgg = podsAggVal.sterms();
		List<StringTermsBucket> podBuckets = podsAgg.buckets().array();

		for (StringTermsBucket podBucket : podBuckets) {
			String podName = podBucket.key().stringValue();

			if (!podBucket.aggregations().containsKey("volumes")) {
				continue;
			}

			Aggregate volumesAggVal = podBucket.aggregations().get("volumes");
			if (volumesAggVal == null || !volumesAggVal.isSterms()) {
				continue;
			}
			StringTermsAggregate volumesAgg = volumesAggVal.sterms();
			List<StringTermsBucket> volumeBuckets = volumesAgg.buckets().array();

			for (StringTermsBucket volumeBucket : volumeBuckets) {
				String volumeName = volumeBucket.key().stringValue();
				Double usedPct = 0.0;
				Double usedBytes = 0.0;
				Double capacityBytes = 0.0;

				if (volumeBucket.aggregations().containsKey("avg_used_pct")) {
					var agg = volumeBucket.aggregations().get("avg_used_pct");
					if (agg.isAvg()) {
						usedPct = agg.avg().value();
					}
				}
				if (volumeBucket.aggregations().containsKey("avg_used_bytes")) {
					var agg = volumeBucket.aggregations().get("avg_used_bytes");
					if (agg.isAvg()) {
						usedBytes = agg.avg().value();
					}
				}
				if (volumeBucket.aggregations().containsKey("avg_capacity_bytes")) {
					var agg = volumeBucket.aggregations().get("avg_capacity_bytes");
					if (agg.isAvg()) {
						capacityBytes = agg.avg().value();
					}
				}

				Map<String, Object> dataPoint = new HashMap<>();
				dataPoint.put("pod_name", podName);
				dataPoint.put("volume_name", volumeName);
				dataPoint.put("volume_used_pct", usedPct);
				dataPoint.put("used_bytes", usedBytes);
				dataPoint.put("volume_size", capacityBytes);

				result.add(dataPoint);
			}
		}
		return result;
	}

	public List<Map<String, Object>> getVolumeInodesMetrics(String hostName, String startTimeStr, String endTimeStr,
			String namespace, List<String> podNames, List<String> volumeNames) throws IOException {

		try {
			Instant start = Common.parseInstant(startTimeStr);
			Instant end = Common.parseInstant(endTimeStr);

			// 1. Try with .keyword field
			List<Map<String, Object>> result = executeInodesSearch(hostName, start, end, namespace, podNames, volumeNames,
					"kubernetes.volume.name.keyword");
			if (result != null && !result.isEmpty()) {
				return result;
			}

			// 2. Fallback to base field
			return executeInodesSearch(hostName, start, end, namespace, podNames, volumeNames,
					"kubernetes.volume.name");

		} catch (Exception e) {
			throw new IOException("Error fetching volume inodes metrics: " + e.getMessage(), e);
		}
	}

	private List<Map<String, Object>> executeInodesSearch(String hostName, Instant start, Instant end,
			String namespace, List<String> podNames, List<String> volumeNames, String volumeField) {
		try {
			SearchResponse<Void> response = client.search(s -> s.index("metrics-*").size(0).query(q -> q.bool(b -> {

				// Flexible Host filter
				b.filter(f -> f.bool(hb -> hb
						.should(s1 -> s1.term(t -> t.field("host.hostname.keyword").value(hostName)))
						.should(s2 -> s2.term(t -> t.field("host.hostname").value(hostName)))
						.should(s3 -> s3.term(t -> t.field("host.name.keyword").value(hostName)))
						.should(s4 -> s4.term(t -> t.field("host.name").value(hostName)))
						.should(s5 -> s5.matchPhrase(mp -> mp.field("host.hostname").query(hostName)))
						.should(s6 -> s6.matchPhrase(mp -> mp.field("host.name").query(hostName)))
						.minimumShouldMatch("1")));

				// Flexible Dataset filter
				b.filter(f -> f.bool(db -> db
						.should(s1 -> s1.matchPhrase(mp -> mp.field("data_stream.dataset").query("kubernetes.volume")))
						.should(s2 -> s2.matchPhrase(mp -> mp.field("event.dataset").query("kubernetes.volume")))
						.should(s3 -> s3.term(t -> t.field("data_stream.dataset").value("kubernetes.volume")))
						.should(s4 -> s4.term(t -> t.field("event.dataset").value("kubernetes.volume")))
						.should(s5 -> s5.exists(e -> e.field("kubernetes.volume.fs.inodes.count")))
						.should(s6 -> s6.exists(e -> e.field("kubernetes.volume.name")))
						.minimumShouldMatch("1")));

				b.filter(f -> f.range(r -> r.date(d -> d.field("@timestamp").gte(start.toString()).lte(end.toString())
						.format("strict_date_optional_time"))));

				if (namespace != null && !namespace.isBlank()) {
					b.filter(f -> f.bool(nb -> nb
							.should(s1 -> s1.term(t -> t.field("kubernetes.namespace.keyword").value(namespace)))
							.should(s2 -> s2.term(t -> t.field("kubernetes.namespace").value(namespace)))
							.should(s3 -> s3.matchPhrase(mp -> mp.field("kubernetes.namespace").query(namespace)))
							.minimumShouldMatch("1")));
				}

				if (podNames != null && !podNames.isEmpty()) {
					b.filter(f -> f.bool(sb -> {
						for (String name : podNames) {
							if (name != null && !name.isBlank()) {
								sb.should(s1 -> s1.term(t -> t.field("kubernetes.pod.name.keyword").value(name)));
								sb.should(s2 -> s2.term(t -> t.field("kubernetes.pod.name").value(name)));
								sb.should(s3 -> s3.matchPhrase(mp -> mp.field("kubernetes.pod.name.keyword").query(name)));
								sb.should(s4 -> s4.matchPhrase(mp -> mp.field("kubernetes.pod.name").query(name)));
							}
						}
						sb.minimumShouldMatch("1");
						return sb;
					}));
				}

				if (volumeNames != null && !volumeNames.isEmpty()) {
					b.filter(f -> f.bool(sb -> {
						for (String name : volumeNames) {
							if (name != null && !name.isBlank()) {
								sb.should(s1 -> s1.term(t -> t.field("kubernetes.volume.name.keyword").value(name)));
								sb.should(s2 -> s2.term(t -> t.field("kubernetes.volume.name").value(name)));
								sb.should(s3 -> s3.matchPhrase(mp -> mp.field("kubernetes.volume.name.keyword").query(name)));
								sb.should(s4 -> s4.matchPhrase(mp -> mp.field("kubernetes.volume.name").query(name)));
							}
						}
						sb.minimumShouldMatch("1");
						return sb;
					}));
				}

				return b;
			})).aggregations("volumes",
					a -> a.terms(t -> t.field(volumeField).size(10)
							.order(List.of(co.elastic.clients.util.NamedValue.of("_key", SortOrder.Asc))))
							.aggregations("inodes_count",
									a2 -> a2.topHits(th -> th.size(1)
											.sort(sort -> sort.field(f -> f.field("@timestamp").order(SortOrder.Desc)))
											.fields(f -> f.field("kubernetes.volume.fs.inodes.count"))))
							.aggregations("inodes_free",
									a2 -> a2.topHits(th -> th.size(1)
											.sort(sort -> sort.field(f -> f.field("@timestamp").order(SortOrder.Desc)))
											.fields(f -> f.field("kubernetes.volume.fs.inodes.free"))))
							.aggregations("inodes_used",
									a2 -> a2.topHits(th -> th.size(1)
											.sort(sort -> sort.field(f -> f.field("@timestamp").order(SortOrder.Desc)))
											.fields(f -> f.field("kubernetes.volume.fs.inodes.used"))))),
					Void.class);

			return processInodesResponse(response);

		} catch (Exception e) {
			logger.warn("Volume inodes search failed for volumeField {}: {}", volumeField, e.getMessage());
			return new ArrayList<>();
		}
	}

	private List<Map<String, Object>> processInodesResponse(SearchResponse<Void> response) {
		List<Map<String, Object>> result = new ArrayList<>();

		if (response == null || response.aggregations() == null || !response.aggregations().containsKey("volumes")) {
			return result;
		}

		Aggregate aggVal = response.aggregations().get("volumes");
		if (aggVal == null || !aggVal.isSterms()) {
			return result;
		}
		StringTermsAggregate volumesAgg = aggVal.sterms();
		List<StringTermsBucket> volumeBuckets = volumesAgg.buckets().array();

		for (StringTermsBucket volumeBucket : volumeBuckets) {
			String volumeName = volumeBucket.key().stringValue();
			Long inodesCount = extractLongFromTopHits(volumeBucket, "inodes_count", "kubernetes.volume.fs.inodes.count");
			Long inodesFree = extractLongFromTopHits(volumeBucket, "inodes_free", "kubernetes.volume.fs.inodes.free");
			Long inodesUsed = extractLongFromTopHits(volumeBucket, "inodes_used", "kubernetes.volume.fs.inodes.used");

			Map<String, Object> dataPoint = new HashMap<>();
			dataPoint.put("volume_name", volumeName);
			dataPoint.put("inodes_count", inodesCount);
			dataPoint.put("inodes_free", inodesFree);
			dataPoint.put("inodes_used", inodesUsed);

			result.add(dataPoint);
		}
		return result;
	}

	private Long extractLongFromTopHits(StringTermsBucket bucket, String aggName, String fieldName) {
		try {
			if (bucket != null && bucket.aggregations() != null && bucket.aggregations().containsKey(aggName)) {
				var agg = bucket.aggregations().get(aggName);
				if (agg != null && agg.isTopHits()) {
					TopHitsAggregate topHits = agg.topHits();
					if (topHits != null && topHits.hits() != null && topHits.hits().total() != null
							&& topHits.hits().total().value() > 0 && !topHits.hits().hits().isEmpty()) {
						var hit = topHits.hits().hits().get(0);
						if (hit.fields() != null && hit.fields().containsKey(fieldName)) {
							var value = hit.fields().get(fieldName);
							if (value != null) {
								Object val = value.to(Object.class);
								if (val instanceof List<?> list && !list.isEmpty()) {
									val = list.get(0);
								}
								if (val instanceof Number num) {
									return num.longValue();
								} else if (val instanceof String str) {
									return Long.parseLong(str);
								}
							}
						}
					}
				}
			}
		} catch (Exception ignored) {
		}
		return 0L;
	}

	public List<Map<String, Object>> getVolumeFsInfo(String hostName, String startTimeStr, String endTimeStr,
			String namespace, List<String> podNames, List<String> volumeNames) throws IOException {

		try {
			Instant start = Common.parseInstant(startTimeStr);
			Instant end = Common.parseInstant(endTimeStr);

			// 1. Try with .keyword field
			List<Map<String, Object>> result = executeFsInfoSearch(hostName, start, end, namespace, podNames, volumeNames,
					"kubernetes.volume.name.keyword");
			if (result != null && !result.isEmpty()) {
				return result;
			}

			// 2. Fallback to base field
			return executeFsInfoSearch(hostName, start, end, namespace, podNames, volumeNames,
					"kubernetes.volume.name");

		} catch (Exception e) {
			throw new IOException("Error fetching volume fs info: " + e.getMessage(), e);
		}
	}

	private List<Map<String, Object>> executeFsInfoSearch(String hostName, Instant start, Instant end,
			String namespace, List<String> podNames, List<String> volumeNames, String volumeField) {
		try {
			SearchResponse<Void> response = client.search(s -> s.index("metrics-*").size(0).query(q -> q.bool(b -> {

				// Flexible Host filter
				b.filter(f -> f.bool(hb -> hb
						.should(s1 -> s1.term(t -> t.field("host.hostname.keyword").value(hostName)))
						.should(s2 -> s2.term(t -> t.field("host.hostname").value(hostName)))
						.should(s3 -> s3.term(t -> t.field("host.name.keyword").value(hostName)))
						.should(s4 -> s4.term(t -> t.field("host.name").value(hostName)))
						.should(s5 -> s5.matchPhrase(mp -> mp.field("host.hostname").query(hostName)))
						.should(s6 -> s6.matchPhrase(mp -> mp.field("host.name").query(hostName)))
						.minimumShouldMatch("1")));

				// Flexible Dataset filter
				b.filter(f -> f.bool(db -> db
						.should(s1 -> s1.matchPhrase(mp -> mp.field("data_stream.dataset").query("kubernetes.volume")))
						.should(s2 -> s2.matchPhrase(mp -> mp.field("event.dataset").query("kubernetes.volume")))
						.should(s3 -> s3.term(t -> t.field("data_stream.dataset").value("kubernetes.volume")))
						.should(s4 -> s4.term(t -> t.field("event.dataset").value("kubernetes.volume")))
						.should(s5 -> s5.exists(e -> e.field("kubernetes.volume.fs.capacity.bytes")))
						.should(s6 -> s6.exists(e -> e.field("kubernetes.volume.name")))
						.minimumShouldMatch("1")));

				b.filter(f -> f.range(r -> r.date(d -> d.field("@timestamp").gte(start.toString()).lte(end.toString())
						.format("strict_date_optional_time"))));

				if (namespace != null && !namespace.isBlank()) {
					b.filter(f -> f.bool(nb -> nb
							.should(s1 -> s1.term(t -> t.field("kubernetes.namespace.keyword").value(namespace)))
							.should(s2 -> s2.term(t -> t.field("kubernetes.namespace").value(namespace)))
							.should(s3 -> s3.matchPhrase(mp -> mp.field("kubernetes.namespace").query(namespace)))
							.minimumShouldMatch("1")));
				}

				if (podNames != null && !podNames.isEmpty()) {
					b.filter(f -> f.bool(sb -> {
						for (String name : podNames) {
							if (name != null && !name.isBlank()) {
								sb.should(s1 -> s1.term(t -> t.field("kubernetes.pod.name.keyword").value(name)));
								sb.should(s2 -> s2.term(t -> t.field("kubernetes.pod.name").value(name)));
								sb.should(s3 -> s3.matchPhrase(mp -> mp.field("kubernetes.pod.name.keyword").query(name)));
								sb.should(s4 -> s4.matchPhrase(mp -> mp.field("kubernetes.pod.name").query(name)));
							}
						}
						sb.minimumShouldMatch("1");
						return sb;
					}));
				}

				if (volumeNames != null && !volumeNames.isEmpty()) {
					b.filter(f -> f.bool(sb -> {
						for (String name : volumeNames) {
							if (name != null && !name.isBlank()) {
								sb.should(s1 -> s1.term(t -> t.field("kubernetes.volume.name.keyword").value(name)));
								sb.should(s2 -> s2.term(t -> t.field("kubernetes.volume.name").value(name)));
								sb.should(s3 -> s3.matchPhrase(mp -> mp.field("kubernetes.volume.name.keyword").query(name)));
								sb.should(s4 -> s4.matchPhrase(mp -> mp.field("kubernetes.volume.name").query(name)));
							}
						}
						sb.minimumShouldMatch("1");
						return sb;
					}));
				}

				return b;
			})).aggregations("volumes", a -> a
					.terms(t -> t.field(volumeField).size(10)
							.order(List.of(co.elastic.clients.util.NamedValue.of("avg_available", SortOrder.Desc))))
					.aggregations("avg_available",
							a2 -> a2.avg(avg -> avg.field("kubernetes.volume.fs.available.bytes")))
					.aggregations("avg_capacity", a2 -> a2.avg(avg -> avg.field("kubernetes.volume.fs.capacity.bytes")))
					.aggregations("avg_used", a2 -> a2.avg(avg -> avg.field("kubernetes.volume.fs.used.bytes")))
					.aggregations("pct_filter", a2 -> a2
							.filter(f -> f.bool(
									bf -> bf.filter(f2 -> f2.exists(e -> e.field("kubernetes.volume.fs.used.pct")))))
							.aggregations("avg_pct", a3 -> a3.avg(avg -> avg.field("kubernetes.volume.fs.used.pct"))))),
					Void.class);

			return processFsInfoResponse(response);

		} catch (Exception e) {
			logger.warn("Volume fs info search failed for volumeField {}: {}", volumeField, e.getMessage());
			return new ArrayList<>();
		}
	}

	private List<Map<String, Object>> processFsInfoResponse(SearchResponse<Void> response) {
		List<Map<String, Object>> result = new ArrayList<>();

		if (response == null || response.aggregations() == null || !response.aggregations().containsKey("volumes")) {
			return result;
		}

		Aggregate aggVal = response.aggregations().get("volumes");
		if (aggVal == null || !aggVal.isSterms()) {
			return result;
		}
		StringTermsAggregate volumesAgg = aggVal.sterms();
		List<StringTermsBucket> volumeBuckets = volumesAgg.buckets().array();

		for (StringTermsBucket volumeBucket : volumeBuckets) {
			String volumeName = volumeBucket.key().stringValue();
			Double availableBytes = 0.0;
			Double capacityBytes = 0.0;
			Double usedBytes = 0.0;
			Double usagePct = 0.0;

			if (volumeBucket.aggregations().containsKey("avg_available")) {
				var agg = volumeBucket.aggregations().get("avg_available");
				if (agg.isAvg()) {
					availableBytes = agg.avg().value();
				}
			}
			if (volumeBucket.aggregations().containsKey("avg_capacity")) {
				var agg = volumeBucket.aggregations().get("avg_capacity");
				if (agg.isAvg()) {
					capacityBytes = agg.avg().value();
				}
			}
			if (volumeBucket.aggregations().containsKey("avg_used")) {
				var agg = volumeBucket.aggregations().get("avg_used");
				if (agg.isAvg()) {
					usedBytes = agg.avg().value();
				}
			}
			if (volumeBucket.aggregations().containsKey("pct_filter")) {
				var filterAggHolder = volumeBucket.aggregations().get("pct_filter");
				if (filterAggHolder.isFilter()) {
					var filterAgg = filterAggHolder.filter();
					if (filterAgg.aggregations().containsKey("avg_pct")) {
						var agg = filterAgg.aggregations().get("avg_pct");
						if (agg.isAvg()) {
							usagePct = agg.avg().value();
						}
					}
				}
			}

			Map<String, Object> dataPoint = new HashMap<>();
			dataPoint.put("volume_name", volumeName);
			dataPoint.put("fs_available_bytes", availableBytes);
			dataPoint.put("fs_capacity_bytes", capacityBytes);
			dataPoint.put("fs_used_bytes", usedBytes);
			dataPoint.put("fs_usage_pct", usagePct);

			result.add(dataPoint);
		}
		return result;
	}

	public List<Map<String, Object>> getUniqueVolumes(String hostName, String startTimeStr, String endTimeStr)
			throws IOException {
		try {
			Instant start = Common.parseInstant(startTimeStr);
			Instant end = Common.parseInstant(endTimeStr);

			// 1. Try with .keyword field
			List<Map<String, Object>> result = fetchUniqueVolumesForField(hostName, start, end, "kubernetes.volume.name.keyword");
			if (result != null && !result.isEmpty()) {
				return result;
			}

			// 2. Fallback to base field
			return fetchUniqueVolumesForField(hostName, start, end, "kubernetes.volume.name");

		} catch (Exception e) {
			throw new IOException("Error fetching unique volumes: " + e.getMessage(), e);
		}
	}

	private List<Map<String, Object>> fetchUniqueVolumesForField(String hostName, Instant start, Instant end, String field) {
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
														.format("strict_date_optional_time"))));
								b.filter(f -> f.bool(hb -> hb
										.should(s1 -> s1.term(t -> t.field("host.hostname.keyword").value(hostName)))
										.should(s2 -> s2.term(t -> t.field("host.hostname").value(hostName)))
										.should(s3 -> s3.term(t -> t.field("host.name.keyword").value(hostName)))
										.should(s4 -> s4.term(t -> t.field("host.name").value(hostName)))
										.should(s5 -> s5.matchPhrase(mp -> mp.field("host.hostname").query(hostName)))
										.should(s6 -> s6.matchPhrase(mp -> mp.field("host.name").query(hostName)))
										.minimumShouldMatch("1")));
								return b;
							}))
					.aggregations("unique_volume", a -> a
							.terms(t -> t
									.field(field)
									.size(10000))),
					Void.class);

			return processUniqueVolumesResponse(response);

		} catch (Exception e) {
			logger.warn("Unique volumes query failed for field {}: {}", field, e.getMessage());
			return new ArrayList<>();
		}
	}

	private List<Map<String, Object>> processUniqueVolumesResponse(SearchResponse<Void> response) {
		List<Map<String, Object>> result = new ArrayList<>();

		if (response == null || response.aggregations() == null || !response.aggregations().containsKey("unique_volume")) {
			return result;
		}

		Aggregate aggVal = response.aggregations().get("unique_volume");
		if (aggVal == null || !aggVal.isSterms()) {
			return result;
		}

		StringTermsAggregate agg = aggVal.sterms();
		for (StringTermsBucket bucket : agg.buckets().array()) {
			Map<String, Object> item = new HashMap<>();
			item.put("key", bucket.key().stringValue());
			item.put("doc_count", bucket.docCount());
			result.add(item);
		}

		return result;
	}
}
