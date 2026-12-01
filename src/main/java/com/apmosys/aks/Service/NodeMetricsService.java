package com.apmosys.aks.Service;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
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
import co.elastic.clients.elasticsearch._types.FieldValue;
import co.elastic.clients.elasticsearch._types.SortOrder;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregation;
import co.elastic.clients.elasticsearch._types.aggregations.AvgAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.CardinalityAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.DateHistogramAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.DateHistogramBucket;
import co.elastic.clients.elasticsearch._types.aggregations.FieldDateMath;
import co.elastic.clients.elasticsearch._types.aggregations.FilterAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.MaxAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsBucket;
import co.elastic.clients.elasticsearch._types.aggregations.TopMetricsAggregate;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import co.elastic.clients.util.NamedValue;
import lombok.RequiredArgsConstructor;

@Service
@RequiredArgsConstructor
public class NodeMetricsService {

	private static final Logger log = LoggerFactory.getLogger(NodeMetricsService.class);

	private final ElasticsearchClient client;

	public static final String timezone = "Asia/Kolkata";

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

	public Map<String, List<Map<String, Object>>> getNodeCpuUsage(String hostName, String startTimeStr,
			String endTimeStr) throws IOException {

		return getNodeMetrics(hostName, startTimeStr, endTimeStr, "kubernetes.node.cpu.usage.nanocores",
				"kubernetes.node.cpu.allocatable.cores");
	}

	public Map<String, List<Map<String, Object>>> getNodeMemoryUsage(String hostName, String startTimeStr,
			String endTimeStr) throws IOException {

		return getNodeMemoryMetrics(hostName, startTimeStr, endTimeStr, "kubernetes.node.memory.usage.bytes",
				"kubernetes.node.memory.capacity.bytes");
	}

	public Map<String, List<Map<String, Object>>> getNodeMemoryWorkingSet(String hostName, String startTimeStr,
			String endTimeStr) throws IOException {

		return getNodeMemoryWorkingSetMetrics(hostName, startTimeStr, endTimeStr,
				"kubernetes.node.memory.workingset.bytes", "kubernetes.node.memory.allocatable.bytes");
	}

	public Map<String, List<Map<String, Object>>> getNodeNetworkRx(String hostName, String startTimeStr,
			String endTimeStr) throws IOException {

		return getNodeNetworkRxMetrics(hostName, startTimeStr, endTimeStr, "kubernetes.node.network.rx.bytes");
	}

	public Map<String, List<Map<String, Object>>> getNodeNetworkTx(String hostName, String startTimeStr,
			String endTimeStr) throws IOException {

		return getNodeNetworkTxMetrics(hostName, startTimeStr, endTimeStr, "kubernetes.node.network.tx.bytes");
	}

	public Map<String, List<Map<String, Object>>> getNodeFilesystemUsage(String hostName, String startTimeStr,
			String endTimeStr) throws IOException {

		return getNodeFilesystemMetrics(hostName, startTimeStr, endTimeStr, "kubernetes.node.fs.used.bytes",
				"kubernetes.node.fs.capacity.bytes");
	}

	public Map<String, List<Map<String, Object>>> getNodeFilesystemInodeUsage(String hostName, String startTimeStr,
			String endTimeStr) throws IOException {

		return getNodeFilesystemInodeMetrics(hostName, startTimeStr, endTimeStr, "kubernetes.node.fs.inodes.used",
				"kubernetes.node.fs.inodes.count");
	}

	public Map<String, Map<String, Object>> getNodeMetadata(String startTimeStr, String endTimeStr, String hostName)
			throws IOException {

		return fetchNodeMetadata(startTimeStr, endTimeStr, hostName);
	}

	public Map<String, Map<String, Object>> getNodePodSummary(String hostName, String startTimeStr, String endTimeStr)
			throws IOException {

		return fetchNodePodSummary(hostName, startTimeStr, endTimeStr);
	}

	private Map<String, List<Map<String, Object>>> getNodeMetrics(String hostName, String startTimeStr,
			String endTimeStr, String usageField, String allocatableField) throws IOException {

		Instant start = Common.parseInstant(startTimeStr);
		Instant end = Common.parseInstant(endTimeStr);
		Duration duration = Duration.between(start, end);
		String intervalString = Common.getInterval(duration);

		// 1. Try keyword field first
		Map<String, List<Map<String, Object>>> result = executeNodeMetrics(hostName, start, end, intervalString,
				usageField, allocatableField, "kubernetes.node.name.keyword");
		if (result != null && !result.isEmpty()) {
			return result;
		}

		// 2. Fallback to base field
		return executeNodeMetrics(hostName, start, end, intervalString, usageField, allocatableField,
				"kubernetes.node.name");
	}

	private Map<String, List<Map<String, Object>>> executeNodeMetrics(String hostName, Instant start, Instant end,
			String intervalString, String usageField, String allocatableField, String nodeField) {

		try {
			SearchResponse<Void> response = client.search(s -> s.index(getIndex()).size(0).query(q -> q.bool(b -> {
				applyHostFilter(b, hostName);
				b.filter(f -> f.bool(bb -> bb.minimumShouldMatch("1")
						.should(sh -> sh.matchPhrase(m -> m.field("data_stream.dataset").query("kubernetes.node")))
						.should(sh -> sh.matchPhrase(m -> m.field("event.dataset").query("kubernetes.node")))
						.should(sh -> sh.term(t -> t.field("data_stream.dataset").value("kubernetes.node")))
						.should(sh -> sh.term(t -> t.field("event.dataset").value("kubernetes.node")))
						.should(sh -> sh.matchPhrase(m -> m.field("data_stream.dataset").query("kubernetes.state_node")))
						.should(sh -> sh.matchPhrase(m -> m.field("event.dataset").query("kubernetes.state_node")))
						.should(sh -> sh.term(t -> t.field("data_stream.dataset").value("kubernetes.state_node")))
						.should(sh -> sh.term(t -> t.field("event.dataset").value("kubernetes.state_node")))
						.should(sh -> sh.exists(e -> e.field(usageField)))));
				b.filter(f -> f.range(r -> r.date(d -> d.field("@timestamp").gte(start.toString())
						.lte(end.toString()).format("strict_date_optional_time"))));
				return b;
			})).aggregations("0",
					a -> a.terms(
							t -> t.field(nodeField).size(10000)
									.order(List.of(NamedValue.of("_key", SortOrder.Asc))))
							.aggregations("1",
									sub -> sub
											.dateHistogram(dh -> dh.field("@timestamp")
													.fixedInterval(fi -> fi.time(intervalString))
													.timeZone(Common.TIME_ZONE)
													.extendedBounds(eb -> eb
															.min(FieldDateMath
																	.of(f -> f.expr(start.toString())))
															.max(FieldDateMath
																	.of(f -> f.expr(end.toString())))))
											.aggregations("2", m -> m.avg(avg -> avg.field(usageField)))
											.aggregations("3",
													m -> m.max(max -> max.field(allocatableField))))),
					Void.class);

			return processNodeCpuResponse(response, start, end, intervalString);

		} catch (Exception e) {
			log.warn("Error fetching node CPU metrics with field {}: {}", nodeField, e.getMessage());
			return new HashMap<>();
		}
	}

	private Map<String, List<Map<String, Object>>> processNodeCpuResponse(SearchResponse<Void> response, Instant start,
			Instant end, String interval) {

		Map<String, List<Map<String, Object>>> rawDataByNode = new HashMap<>();

		if (response == null || response.aggregations() == null || !response.aggregations().containsKey("0")) {
			return rawDataByNode;
		}

		StringTermsAggregate nodeTerms = response.aggregations().get("0").sterms();

		for (StringTermsBucket nodeBucket : nodeTerms.buckets().array()) {

			String nodeName = nodeBucket.key().stringValue();
			if (!nodeBucket.aggregations().containsKey("1")) {
				continue;
			}
			DateHistogramAggregate dateHistogram = nodeBucket.aggregations().get("1").dateHistogram();

			for (DateHistogramBucket timeBucket : dateHistogram.buckets().array()) {

				long epochMillis = timeBucket.key();
				String timeBucketKey = Common.dateTimeFormatter.format(
						ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.of(Common.TIME_ZONE)));
				timeBucketKey = Common.formatTime(timeBucketKey, interval);

				double usage = 0.0;
				if (timeBucket.aggregations().containsKey("2") && timeBucket.aggregations().get("2").isAvg()
						&& timeBucket.aggregations().get("2").avg() != null) {
					usage = timeBucket.aggregations().get("2").avg().value();
				}

				double allocatable = 0.0;
				if (timeBucket.aggregations().containsKey("3") && timeBucket.aggregations().get("3").isMax()
						&& timeBucket.aggregations().get("3").max() != null) {
					allocatable = timeBucket.aggregations().get("3").max().value();
				}

				if (Double.isNaN(usage) || Double.isInfinite(usage)) {
					usage = 0.0;
				}
				if (Double.isNaN(allocatable) || Double.isInfinite(allocatable)) {
					allocatable = 0.0;
				}

				double usageCores = usage / 1_000_000_000d;

				Map<String, Object> dataPoint = new HashMap<>();
				dataPoint.put("time_bucket", timeBucketKey);
				if (timeBucket.docCount() == 0) {
					dataPoint.put("cpu_usage_nanocores", null);
					dataPoint.put("cpu_allocatable_cores", null);
					dataPoint.put("cpu_usage_pct", null);
				} else {
					dataPoint.put("cpu_usage_nanocores", usageCores);
					dataPoint.put("cpu_allocatable_cores", allocatable);
					double cpuPct = allocatable > 0 ? (usageCores / allocatable) * 100 : 0.0;
					cpuPct = Math.round(cpuPct * 100.0) / 100.0;
					dataPoint.put("cpu_usage_pct", cpuPct);
				}

				rawDataByNode.computeIfAbsent(nodeName, k -> new ArrayList<>()).add(dataPoint);
			}
		}

		return fillMissingBucketsForNodeResponse(rawDataByNode, start, end, interval);
	}

	private Map<String, List<Map<String, Object>>> fillMissingBucketsForNodeResponse(
			Map<String, List<Map<String, Object>>> rawDataByNode, Instant start, Instant end, String interval) {

		Map<String, List<Map<String, Object>>> finalResult = new HashMap<>();

		for (Map.Entry<String, List<Map<String, Object>>> entry : rawDataByNode.entrySet()) {

			String nodeName = entry.getKey();
			List<Map<String, Object>> nodeData = entry.getValue();

			List<Map<String, Object>> filledData = Common.fillMissingBuckets(nodeData, start, end, interval);

			for (Map<String, Object> point : filledData) {
				point.putIfAbsent("cpu_usage_nanocores", null);
				point.putIfAbsent("cpu_allocatable_cores", null);
			}

			finalResult.put(nodeName, filledData);
		}

		return sortNodesByLastBucketValue(finalResult, "cpu_usage_nanocores", interval);
	}

	private Map<String, List<Map<String, Object>>> getNodeMemoryMetrics(String hostName, String startTimeStr,
			String endTimeStr, String usageField, String capacityField) throws IOException {

		Instant start = Common.parseInstant(startTimeStr);
		Instant end = Common.parseInstant(endTimeStr);
		Duration duration = Duration.between(start, end);
		String intervalString = Common.getInterval(duration);

		// 1. Try keyword field first
		Map<String, List<Map<String, Object>>> result = executeNodeMemoryMetrics(hostName, start, end, intervalString,
				usageField, capacityField, "kubernetes.node.name.keyword");
		if (result != null && !result.isEmpty()) {
			return result;
		}

		// 2. Fallback to base field
		return executeNodeMemoryMetrics(hostName, start, end, intervalString, usageField, capacityField,
				"kubernetes.node.name");
	}

	private Map<String, List<Map<String, Object>>> executeNodeMemoryMetrics(String hostName, Instant start, Instant end,
			String intervalString, String usageField, String capacityField, String nodeField) {

		try {
			SearchResponse<Void> response = client.search(s -> s.index(getIndex()).size(0).query(q -> q.bool(b -> {
				applyHostFilter(b, hostName);
				b.filter(f -> f.bool(bb -> bb.minimumShouldMatch("1")
						.should(sh -> sh.matchPhrase(m -> m.field("data_stream.dataset").query("kubernetes.node")))
						.should(sh -> sh.matchPhrase(m -> m.field("event.dataset").query("kubernetes.node")))
						.should(sh -> sh.term(t -> t.field("data_stream.dataset").value("kubernetes.node")))
						.should(sh -> sh.term(t -> t.field("event.dataset").value("kubernetes.node")))
						.should(sh -> sh.matchPhrase(m -> m.field("data_stream.dataset").query("kubernetes.state_node")))
						.should(sh -> sh.matchPhrase(m -> m.field("event.dataset").query("kubernetes.state_node")))
						.should(sh -> sh.term(t -> t.field("data_stream.dataset").value("kubernetes.state_node")))
						.should(sh -> sh.term(t -> t.field("event.dataset").value("kubernetes.state_node")))
						.should(sh -> sh.exists(e -> e.field(usageField)))));
				b.filter(f -> f.range(r -> r.date(d -> d.field("@timestamp").gte(start.toString())
						.lte(end.toString()).format("strict_date_optional_time"))));
				return b;
			})).aggregations("0",
					a -> a.terms(
							t -> t.field(nodeField).size(10000)
									.order(List.of(NamedValue.of("_key", SortOrder.Asc))))
							.aggregations("1",
									sub -> sub
											.dateHistogram(dh -> dh.field("@timestamp")
													.fixedInterval(fi -> fi.time(intervalString))
													.timeZone(Common.TIME_ZONE)
													.extendedBounds(eb -> eb
															.min(FieldDateMath
																	.of(f -> f.expr(start.toString())))
															.max(FieldDateMath
																	.of(f -> f.expr(end.toString())))))
											.aggregations("2", m -> m.avg(avg -> avg.field(usageField)))
											.aggregations("3", m -> m.max(max -> max.field(capacityField))))),
					Void.class);

			return processNodeMemoryResponse(response, start, end, intervalString);

		} catch (Exception e) {
			log.warn("Error fetching node memory metrics with field {}: {}", nodeField, e.getMessage());
			return new HashMap<>();
		}
	}

	private Map<String, List<Map<String, Object>>> processNodeMemoryResponse(SearchResponse<Void> response,
			Instant start, Instant end, String interval) {

		Map<String, List<Map<String, Object>>> rawDataByNode = new HashMap<>();

		if (response == null || response.aggregations() == null || !response.aggregations().containsKey("0")) {
			return rawDataByNode;
		}

		StringTermsAggregate nodeTerms = response.aggregations().get("0").sterms();

		for (StringTermsBucket nodeBucket : nodeTerms.buckets().array()) {

			String nodeName = nodeBucket.key().stringValue();
			if (!nodeBucket.aggregations().containsKey("1")) {
				continue;
			}
			DateHistogramAggregate histogram = nodeBucket.aggregations().get("1").dateHistogram();

			for (DateHistogramBucket timeBucket : histogram.buckets().array()) {

				long epochMillis = timeBucket.key();
				String timeBucketKey = Common.dateTimeFormatter.format(
						ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.of(Common.TIME_ZONE)));
				timeBucketKey = Common.formatTime(timeBucketKey, interval);

				double usageBytes = 0.0;
				if (timeBucket.aggregations().containsKey("2") && timeBucket.aggregations().get("2").isAvg()
						&& timeBucket.aggregations().get("2").avg() != null) {
					usageBytes = timeBucket.aggregations().get("2").avg().value();
				}

				double capacityBytes = 0.0;
				if (timeBucket.aggregations().containsKey("3") && timeBucket.aggregations().get("3").isMax()
						&& timeBucket.aggregations().get("3").max() != null) {
					capacityBytes = timeBucket.aggregations().get("3").max().value();
				}

				if (Double.isNaN(usageBytes) || Double.isInfinite(usageBytes)) {
					usageBytes = 0.0;
				}
				if (Double.isNaN(capacityBytes) || Double.isInfinite(capacityBytes)) {
					capacityBytes = 0.0;
				}

				// bytes → GB
				double usageGb = usageBytes / (1024d * 1024d * 1024d);
				double capacityGb = capacityBytes / (1024d * 1024d * 1024d);

				// memory %
				double memPct = capacityGb > 0 ? (usageGb / capacityGb) * 100 : 0.0;
				memPct = Math.round(memPct * 100.0) / 100.0;

				Map<String, Object> dataPoint = new HashMap<>();
				dataPoint.put("time_bucket", timeBucketKey);
				if (timeBucket.docCount() == 0) {
					dataPoint.put("memory_usage_gb", null);
					dataPoint.put("memory_capacity_gb", null);
					dataPoint.put("memory_usage_pct", null);
				} else {
					dataPoint.put("memory_usage_gb", usageGb);
					dataPoint.put("memory_capacity_gb", capacityGb);
					dataPoint.put("memory_usage_pct", memPct);
				}

				rawDataByNode.computeIfAbsent(nodeName, k -> new ArrayList<>()).add(dataPoint);
			}
		}

		return fillMissingBucketsForNodeMemoryResponse(rawDataByNode, start, end, interval);
	}

	private Map<String, List<Map<String, Object>>> fillMissingBucketsForNodeMemoryResponse(
			Map<String, List<Map<String, Object>>> rawDataByNode, Instant start, Instant end, String interval) {

		Map<String, List<Map<String, Object>>> finalResult = new HashMap<>();

		for (Map.Entry<String, List<Map<String, Object>>> entry : rawDataByNode.entrySet()) {

			List<Map<String, Object>> filled = Common.fillMissingBuckets(entry.getValue(), start, end, interval);

			for (Map<String, Object> point : filled) {
				point.putIfAbsent("memory_usage_gb", null);
				point.putIfAbsent("memory_capacity_gb", null);
				point.putIfAbsent("memory_usage_pct", null);
			}

			finalResult.put(entry.getKey(), filled);
		}

		return sortNodesByLastBucketValue(finalResult, "memory_usage_pct", interval);
	}

	private Map<String, List<Map<String, Object>>> getNodeMemoryWorkingSetMetrics(String hostName, String startTimeStr,
			String endTimeStr, String usageField, String allocatableField) throws IOException {

		Instant start = Common.parseInstant(startTimeStr);
		Instant end = Common.parseInstant(endTimeStr);
		Duration duration = Duration.between(start, end);
		String intervalString = Common.getInterval(duration);

		// 1. Try keyword field first
		Map<String, List<Map<String, Object>>> result = executeNodeMemoryWorkingSetMetrics(hostName, start, end,
				intervalString, usageField, allocatableField, "kubernetes.node.name.keyword");
		if (result != null && !result.isEmpty()) {
			return result;
		}

		// 2. Fallback to base field
		return executeNodeMemoryWorkingSetMetrics(hostName, start, end, intervalString, usageField, allocatableField,
				"kubernetes.node.name");
	}

	private Map<String, List<Map<String, Object>>> executeNodeMemoryWorkingSetMetrics(String hostName, Instant start,
			Instant end, String intervalString, String usageField, String allocatableField, String nodeField) {

		try {
			SearchResponse<Void> response = client.search(s -> s.index(getIndex()).size(0).query(q -> q.bool(b -> {
				applyHostFilter(b, hostName);
				b.filter(f -> f.bool(bb -> bb.minimumShouldMatch("1")
						.should(sh -> sh.matchPhrase(m -> m.field("data_stream.dataset").query("kubernetes.node")))
						.should(sh -> sh.matchPhrase(m -> m.field("event.dataset").query("kubernetes.node")))
						.should(sh -> sh.term(t -> t.field("data_stream.dataset").value("kubernetes.node")))
						.should(sh -> sh.term(t -> t.field("event.dataset").value("kubernetes.node")))
						.should(sh -> sh.matchPhrase(m -> m.field("data_stream.dataset").query("kubernetes.state_node")))
						.should(sh -> sh.matchPhrase(m -> m.field("event.dataset").query("kubernetes.state_node")))
						.should(sh -> sh.term(t -> t.field("data_stream.dataset").value("kubernetes.state_node")))
						.should(sh -> sh.term(t -> t.field("event.dataset").value("kubernetes.state_node")))
						.should(sh -> sh.exists(e -> e.field(usageField)))));
				b.filter(f -> f.range(r -> r.date(d -> d.field("@timestamp").gte(start.toString())
						.lte(end.toString()).format("strict_date_optional_time"))));
				return b;
			})).aggregations("0",
					a -> a.terms(
							t -> t.field(nodeField).size(10000)
									.order(List.of(NamedValue.of("_key", SortOrder.Asc))))
							.aggregations("1",
									sub -> sub
											.dateHistogram(dh -> dh.field("@timestamp")
													.fixedInterval(fi -> fi.time(intervalString))
													.timeZone(Common.TIME_ZONE)
													.extendedBounds(eb -> eb
															.min(FieldDateMath
																	.of(f -> f.expr(start.toString())))
															.max(FieldDateMath
																	.of(f -> f.expr(end.toString())))))
											.aggregations("2", m -> m.avg(avg -> avg.field(usageField)))
											.aggregations("3",
													m -> m.max(max -> max.field(allocatableField))))),
					Void.class);

			return processNodeMemoryWorkingSetResponse(response, start, end, intervalString);

		} catch (Exception e) {
			log.warn("Error fetching node memory working set metrics with field {}: {}", nodeField, e.getMessage());
			return new HashMap<>();
		}
	}

	private Map<String, List<Map<String, Object>>> processNodeMemoryWorkingSetResponse(SearchResponse<Void> response,
			Instant start, Instant end, String interval) {

		Map<String, List<Map<String, Object>>> rawDataByNode = new HashMap<>();

		if (response == null || response.aggregations() == null || !response.aggregations().containsKey("0")) {
			return rawDataByNode;
		}

		StringTermsAggregate nodeTerms = response.aggregations().get("0").sterms();

		for (StringTermsBucket nodeBucket : nodeTerms.buckets().array()) {

			String nodeName = nodeBucket.key().stringValue();
			if (!nodeBucket.aggregations().containsKey("1")) {
				continue;
			}
			DateHistogramAggregate histogram = nodeBucket.aggregations().get("1").dateHistogram();

			for (DateHistogramBucket timeBucket : histogram.buckets().array()) {

				long epochMillis = timeBucket.key();
				String timeBucketKey = Common.dateTimeFormatter.format(
						ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.of(Common.TIME_ZONE)));
				timeBucketKey = Common.formatTime(timeBucketKey, interval);

				double usageBytes = 0.0;
				if (timeBucket.aggregations().containsKey("2") && timeBucket.aggregations().get("2").isAvg()
						&& timeBucket.aggregations().get("2").avg() != null) {
					usageBytes = timeBucket.aggregations().get("2").avg().value();
				}

				double allocatableBytes = 0.0;
				if (timeBucket.aggregations().containsKey("3") && timeBucket.aggregations().get("3").isMax()
						&& timeBucket.aggregations().get("3").max() != null) {
					allocatableBytes = timeBucket.aggregations().get("3").max().value();
				}

				if (Double.isNaN(usageBytes) || Double.isInfinite(usageBytes)) {
					usageBytes = 0.0;
				}
				if (Double.isNaN(allocatableBytes) || Double.isInfinite(allocatableBytes)) {
					allocatableBytes = 0.0;
				}

				// bytes → GB
				double usageGb = usageBytes / (1024d * 1024d * 1024d);
				double allocatableGb = allocatableBytes / (1024d * 1024d * 1024d);

				// % usage
				double memPct = allocatableGb > 0 ? (usageGb / allocatableGb) * 100 : 0.0;
				memPct = Math.round(memPct * 100.0) / 100.0;

				Map<String, Object> dataPoint = new HashMap<>();
				dataPoint.put("time_bucket", timeBucketKey);
				if (timeBucket.docCount() == 0) {
					dataPoint.put("memory_workingset_gb", null);
					dataPoint.put("memory_allocatable_gb", null);
					dataPoint.put("memory_workingset_pct", null);
				} else {
					dataPoint.put("memory_workingset_gb", usageGb);
					dataPoint.put("memory_allocatable_gb", allocatableGb);
					dataPoint.put("memory_workingset_pct", memPct);
				}

				rawDataByNode.computeIfAbsent(nodeName, k -> new ArrayList<>()).add(dataPoint);
			}
		}

		return fillMissingBucketsForNodeMemoryWorkingSetResponse(rawDataByNode, start, end, interval);
	}

	private Map<String, List<Map<String, Object>>> fillMissingBucketsForNodeMemoryWorkingSetResponse(
			Map<String, List<Map<String, Object>>> rawDataByNode, Instant start, Instant end, String interval) {

		Map<String, List<Map<String, Object>>> finalResult = new HashMap<>();

		for (Map.Entry<String, List<Map<String, Object>>> entry : rawDataByNode.entrySet()) {

			List<Map<String, Object>> filled = Common.fillMissingBuckets(entry.getValue(), start, end, interval);

			for (Map<String, Object> point : filled) {
				point.putIfAbsent("memory_workingset_gb", null);
				point.putIfAbsent("memory_allocatable_gb", null);
				point.putIfAbsent("memory_workingset_pct", null);
			}

			finalResult.put(entry.getKey(), filled);
		}

		return sortNodesByLastBucketValue(finalResult, "memory_workingset_pct", interval);
	}

	private Map<String, List<Map<String, Object>>> getNodeNetworkRxMetrics(String hostName, String startTimeStr,
			String endTimeStr, String rxField) throws IOException {

		Instant start = Common.parseInstant(startTimeStr);
		Instant end = Common.parseInstant(endTimeStr);
		Duration duration = Duration.between(start, end);
		String intervalString = Common.getInterval(duration);

		// 1. Try keyword field first
		Map<String, List<Map<String, Object>>> result = executeNodeNetworkRxMetrics(hostName, start, end, intervalString,
				rxField, "kubernetes.node.name.keyword");
		if (result != null && !result.isEmpty()) {
			return result;
		}

		// 2. Fallback to base field
		return executeNodeNetworkRxMetrics(hostName, start, end, intervalString, rxField, "kubernetes.node.name");
	}

	private Map<String, List<Map<String, Object>>> executeNodeNetworkRxMetrics(String hostName, Instant start,
			Instant end, String intervalString, String rxField, String nodeField) {

		try {
			SearchResponse<Void> response = client.search(
					s -> s.index(getIndex()).size(0).query(q -> q.bool(b -> {
						applyHostFilter(b, hostName);
						b.filter(f -> f.bool(bb -> bb.minimumShouldMatch("1")
								.should(sh -> sh.matchPhrase(m -> m.field("data_stream.dataset").query("kubernetes.node")))
								.should(sh -> sh.matchPhrase(m -> m.field("event.dataset").query("kubernetes.node")))
								.should(sh -> sh.term(t -> t.field("data_stream.dataset").value("kubernetes.node")))
								.should(sh -> sh.term(t -> t.field("event.dataset").value("kubernetes.node")))
								.should(sh -> sh.exists(e -> e.field(rxField)))));
						b.filter(f -> f.range(r -> r.date(d -> d.field("@timestamp").gte(start.toString())
								.lte(end.toString()).format("strict_date_optional_time"))));
						return b;
					}))
							.aggregations("0", a -> a
									.terms(t -> t.field(nodeField).size(10000)
											.order(List.of(NamedValue.of("_key", SortOrder.Asc))))
									.aggregations("1",
											sub -> sub
													.dateHistogram(dh -> dh.field("@timestamp")
															.fixedInterval(fi -> fi.time(intervalString))
															.timeZone(Common.TIME_ZONE)
															.extendedBounds(eb -> eb
																	.min(FieldDateMath
																			.of(f -> f.expr(start.toString())))
																	.max(FieldDateMath
																			.of(f -> f.expr(end.toString())))))
													.aggregations("2", m -> m.max(max -> max.field(rxField))))),
					Void.class);

			return processNodeNetworkRxResponse(response, start, end, intervalString);

		} catch (Exception e) {
			log.warn("Error fetching node network RX metrics with field {}: {}", nodeField, e.getMessage());
			return new HashMap<>();
		}
	}

	private Map<String, List<Map<String, Object>>> processNodeNetworkRxResponse(SearchResponse<Void> response,
			Instant start, Instant end, String interval) {

		Map<String, List<Map<String, Object>>> rawDataByNode = new HashMap<>();

		if (response == null || response.aggregations() == null || !response.aggregations().containsKey("0")) {
			return rawDataByNode;
		}

		StringTermsAggregate nodeTerms = response.aggregations().get("0").sterms();

		for (StringTermsBucket nodeBucket : nodeTerms.buckets().array()) {

			String nodeName = nodeBucket.key().stringValue();
			if (!nodeBucket.aggregations().containsKey("1")) {
				continue;
			}
			DateHistogramAggregate histogram = nodeBucket.aggregations().get("1").dateHistogram();

			for (DateHistogramBucket timeBucket : histogram.buckets().array()) {

				long epochMillis = timeBucket.key();

				String timeBucketKey = Common.dateTimeFormatter.format(
						ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.of(Common.TIME_ZONE)));

				timeBucketKey = Common.formatTime(timeBucketKey, interval);

				double rxBytes = 0.0;
				if (timeBucket.aggregations().containsKey("2") && timeBucket.aggregations().get("2").isMax()
						&& timeBucket.aggregations().get("2").max() != null) {
					rxBytes = timeBucket.aggregations().get("2").max().value();
				}
				if (Double.isNaN(rxBytes) || Double.isInfinite(rxBytes)) {
					rxBytes = 0.0;
				}

				Map<String, Object> dataPoint = new HashMap<>();
				dataPoint.put("time_bucket", timeBucketKey);

				// STORE REAL TIMESTAMP (CRITICAL)
				dataPoint.put("epoch_millis", epochMillis);

				if (timeBucket.docCount() == 0) {
					dataPoint.put("network_rx_bytes", null);
				} else {
					dataPoint.put("network_rx_bytes", rxBytes);
				}

				rawDataByNode.computeIfAbsent(nodeName, k -> new ArrayList<>()).add(dataPoint);
			}
		}

		Map<String, List<Map<String, Object>>> filled = fillMissingBucketsForNodeNetworkRxResponse(rawDataByNode, start,
				end, interval);

		computeNetworkRxKbps(filled);

		// cleanup internal field
		filled.values().forEach(list -> list.forEach(p -> p.remove("epoch_millis")));

		return sortNodesByLastBucketValue(filled, "network_rx_kbps", interval);
	}

	private Map<String, List<Map<String, Object>>> fillMissingBucketsForNodeNetworkRxResponse(
			Map<String, List<Map<String, Object>>> rawDataByNode, Instant start, Instant end, String interval) {

		Map<String, List<Map<String, Object>>> finalResult = new HashMap<>();

		long stepMillis = interval.equals("1h") ? 60 * 60 * 1000L
				: interval.equals("1d") ? 24 * 60 * 60 * 1000L : 60 * 1000L; // 1m

		for (Map.Entry<String, List<Map<String, Object>>> entry : rawDataByNode.entrySet()) {

			List<Map<String, Object>> filled = Common.fillMissingBuckets(entry.getValue(), start, end, interval);

			filled.sort(Comparator.comparing(p -> (String) p.get("time_bucket")));

			Long lastEpoch = null;

			for (Map<String, Object> point : filled) {

				point.putIfAbsent("network_rx_bytes", null);

				if (!point.containsKey("epoch_millis")) {
					if (lastEpoch == null) {
						// first missing bucket → align with start
						point.put("epoch_millis", start.toEpochMilli());
					} else {
						point.put("epoch_millis", lastEpoch + stepMillis);
					}
				}

				lastEpoch = (Long) point.get("epoch_millis");
			}

			finalResult.put(entry.getKey(), filled);
		}

		return finalResult;
	}

	private void computeNetworkRxKbps(Map<String, List<Map<String, Object>>> data) {

		for (List<Map<String, Object>> points : data.values()) {

			Double prevBytes = null;
			Long prevTimeMillis = null;

			for (Map<String, Object> point : points) {

				Object bytesObj = point.get("network_rx_bytes");
				if (bytesObj == null) {
					point.put("network_rx_kbps", null);
					prevBytes = null;
					prevTimeMillis = null;
					continue;
				}

				double currentBytes = ((Number) bytesObj).doubleValue();
				long currentTimeMillis = (long) point.get("epoch_millis");

				double kbps = 0.0;

				if (prevBytes != null && prevTimeMillis != null && currentBytes >= prevBytes) {

					long deltaMillis = currentTimeMillis - prevTimeMillis;

					if (deltaMillis > 0) {
						double deltaBytes = currentBytes - prevBytes;
						kbps = (deltaBytes / (deltaMillis / 1000d)) / 1024d;
					}
				}

				kbps = Math.round(kbps * 100.0) / 100.0;
				point.put("network_rx_kbps", kbps);

				prevBytes = currentBytes;
				prevTimeMillis = currentTimeMillis;
			}
		}
	}

	private Map<String, List<Map<String, Object>>> getNodeNetworkTxMetrics(String hostName, String startTimeStr,
			String endTimeStr, String txField) throws IOException {

		Instant start = Common.parseInstant(startTimeStr);
		Instant end = Common.parseInstant(endTimeStr);
		Duration duration = Duration.between(start, end);
		String intervalString = Common.getInterval(duration);

		// 1. Try keyword field first
		Map<String, List<Map<String, Object>>> result = executeNodeNetworkTxMetrics(hostName, start, end, intervalString,
				txField, "kubernetes.node.name.keyword");
		if (result != null && !result.isEmpty()) {
			return result;
		}

		// 2. Fallback to base field
		return executeNodeNetworkTxMetrics(hostName, start, end, intervalString, txField, "kubernetes.node.name");
	}

	private Map<String, List<Map<String, Object>>> executeNodeNetworkTxMetrics(String hostName, Instant start,
			Instant end, String intervalString, String txField, String nodeField) {

		try {
			SearchResponse<Void> response = client.search(
					s -> s.index(getIndex()).size(0).query(q -> q.bool(b -> {
						applyHostFilter(b, hostName);
						b.filter(f -> f.bool(bb -> bb.minimumShouldMatch("1")
								.should(sh -> sh.matchPhrase(m -> m.field("data_stream.dataset").query("kubernetes.node")))
								.should(sh -> sh.matchPhrase(m -> m.field("event.dataset").query("kubernetes.node")))
								.should(sh -> sh.term(t -> t.field("data_stream.dataset").value("kubernetes.node")))
								.should(sh -> sh.term(t -> t.field("event.dataset").value("kubernetes.node")))
								.should(sh -> sh.exists(e -> e.field(txField)))));
						b.filter(f -> f.range(r -> r.date(d -> d.field("@timestamp").gte(start.toString())
								.lte(end.toString()).format("strict_date_optional_time"))));
						return b;
					}))
							.aggregations("0", a -> a
									.terms(t -> t.field(nodeField).size(10000)
											.order(List.of(NamedValue.of("_key", SortOrder.Asc))))
									.aggregations("1",
											sub -> sub
													.dateHistogram(dh -> dh.field("@timestamp")
															.fixedInterval(fi -> fi.time(intervalString))
															.timeZone(Common.TIME_ZONE)
															.extendedBounds(eb -> eb
																	.min(FieldDateMath
																			.of(f -> f.expr(start.toString())))
																	.max(FieldDateMath
																			.of(f -> f.expr(end.toString())))))
													.aggregations("2", m -> m.max(max -> max.field(txField))))),
					Void.class);

			return processNodeNetworkTxResponse(response, start, end, intervalString);

		} catch (Exception e) {
			log.warn("Error fetching node network TX metrics with field {}: {}", nodeField, e.getMessage());
			return new HashMap<>();
		}
	}

	private Map<String, List<Map<String, Object>>> processNodeNetworkTxResponse(SearchResponse<Void> response,
			Instant start, Instant end, String interval) {

		Map<String, List<Map<String, Object>>> rawDataByNode = new HashMap<>();

		if (response == null || response.aggregations() == null || !response.aggregations().containsKey("0")) {
			return rawDataByNode;
		}

		StringTermsAggregate nodeTerms = response.aggregations().get("0").sterms();

		for (StringTermsBucket nodeBucket : nodeTerms.buckets().array()) {

			String nodeName = nodeBucket.key().stringValue();
			if (!nodeBucket.aggregations().containsKey("1")) {
				continue;
			}
			DateHistogramAggregate histogram = nodeBucket.aggregations().get("1").dateHistogram();

			for (DateHistogramBucket timeBucket : histogram.buckets().array()) {

				long epochMillis = timeBucket.key();

				String timeBucketKey = Common.dateTimeFormatter.format(
						ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.of(Common.TIME_ZONE)));

				timeBucketKey = Common.formatTime(timeBucketKey, interval);

				double txBytes = 0.0;
				if (timeBucket.aggregations().containsKey("2") && timeBucket.aggregations().get("2").isMax()
						&& timeBucket.aggregations().get("2").max() != null) {
					txBytes = timeBucket.aggregations().get("2").max().value();
				}
				if (Double.isNaN(txBytes) || Double.isInfinite(txBytes)) {
					txBytes = 0.0;
				}

				Map<String, Object> dataPoint = new HashMap<>();
				dataPoint.put("time_bucket", timeBucketKey);
				dataPoint.put("epoch_millis", epochMillis);
				if (timeBucket.docCount() == 0) {
					dataPoint.put("network_tx_bytes", null);
				} else {
					dataPoint.put("network_tx_bytes", txBytes);
				}

				rawDataByNode.computeIfAbsent(nodeName, k -> new ArrayList<>()).add(dataPoint);
			}
		}

		Map<String, List<Map<String, Object>>> filled = fillMissingBucketsForNodeNetworkTxResponse(rawDataByNode, start,
				end, interval);

		computeNetworkTxKbps(filled);

		// remove internal field
		filled.values().forEach(list -> list.forEach(p -> p.remove("epoch_millis")));

		return sortNodesByLastBucketValue(filled, "network_tx_kbps", interval);
	}

	private Map<String, List<Map<String, Object>>> fillMissingBucketsForNodeNetworkTxResponse(
			Map<String, List<Map<String, Object>>> rawDataByNode, Instant start, Instant end, String interval) {

		Map<String, List<Map<String, Object>>> finalResult = new HashMap<>();

		long stepMillis = interval.equals("1h") ? 60 * 60 * 1000L
				: interval.equals("1d") ? 24 * 60 * 60 * 1000L : 60 * 1000L;

		for (Map.Entry<String, List<Map<String, Object>>> entry : rawDataByNode.entrySet()) {

			List<Map<String, Object>> filled = Common.fillMissingBuckets(entry.getValue(), start, end, interval);

			filled.sort(Comparator.comparing(p -> (String) p.get("time_bucket")));

			Long lastEpoch = null;

			for (Map<String, Object> point : filled) {

				point.putIfAbsent("network_tx_bytes", null);

				if (!point.containsKey("epoch_millis")) {
					if (lastEpoch == null) {
						point.put("epoch_millis", start.toEpochMilli());
					} else {
						point.put("epoch_millis", lastEpoch + stepMillis);
					}
				}

				lastEpoch = (Long) point.get("epoch_millis");
			}

			finalResult.put(entry.getKey(), filled);
		}

		return finalResult;
	}

	private void computeNetworkTxKbps(Map<String, List<Map<String, Object>>> data) {

		for (List<Map<String, Object>> points : data.values()) {

			Double prevBytes = null;
			Long prevTimeMillis = null;

			for (Map<String, Object> point : points) {

				Object bytesObj = point.get("network_tx_bytes");
				if (bytesObj == null) {
					point.put("network_tx_kbps", null);
					prevBytes = null;
					prevTimeMillis = null;
					continue;
				}

				double currentBytes = ((Number) bytesObj).doubleValue();
				long currentTimeMillis = (long) point.get("epoch_millis");

				double kbps = 0.0;

				if (prevBytes != null && prevTimeMillis != null && currentBytes >= prevBytes) {

					long deltaMillis = currentTimeMillis - prevTimeMillis;

					if (deltaMillis > 0) {
						double deltaBytes = currentBytes - prevBytes;
						kbps = (deltaBytes / (deltaMillis / 1000d)) / 1024d;
					}
				}

				kbps = Math.round(kbps * 100.0) / 100.0;
				point.put("network_tx_kbps", kbps);

				prevBytes = currentBytes;
				prevTimeMillis = currentTimeMillis;
			}
		}
	}

	private Map<String, List<Map<String, Object>>> getNodeFilesystemMetrics(String hostName, String startTimeStr,
			String endTimeStr, String usedField, String capacityField) throws IOException {

		Instant start = Common.parseInstant(startTimeStr);
		Instant end = Common.parseInstant(endTimeStr);
		Duration duration = Duration.between(start, end);
		String intervalString = Common.getInterval(duration);

		// 1. Try keyword field first
		Map<String, List<Map<String, Object>>> result = executeNodeFilesystemMetrics(hostName, start, end, intervalString,
				usedField, capacityField, "kubernetes.node.name.keyword");
		if (result != null && !result.isEmpty()) {
			return result;
		}

		// 2. Fallback to base field
		return executeNodeFilesystemMetrics(hostName, start, end, intervalString, usedField, capacityField,
				"kubernetes.node.name");
	}

	private Map<String, List<Map<String, Object>>> executeNodeFilesystemMetrics(String hostName, Instant start,
			Instant end, String intervalString, String usedField, String capacityField, String nodeField) {

		try {
			SearchResponse<Void> response = client.search(
					s -> s.index(getIndex()).size(0).query(q -> q.bool(b -> {
						applyHostFilter(b, hostName);
						b.filter(f -> f.bool(bb -> bb.minimumShouldMatch("1")
								.should(sh -> sh.matchPhrase(m -> m.field("data_stream.dataset").query("kubernetes.node")))
								.should(sh -> sh.matchPhrase(m -> m.field("event.dataset").query("kubernetes.node")))
								.should(sh -> sh.term(t -> t.field("data_stream.dataset").value("kubernetes.node")))
								.should(sh -> sh.term(t -> t.field("event.dataset").value("kubernetes.node")))
								.should(sh -> sh.exists(e -> e.field(usedField)))));
						b.filter(f -> f.range(r -> r.date(d -> d.field("@timestamp").gte(start.toString())
								.lte(end.toString()).format("strict_date_optional_time"))));
						return b;
					}))
							.aggregations("0", a -> a
									.terms(t -> t.field(nodeField).size(10000)
											.order(List.of(NamedValue.of("_key", SortOrder.Asc))))
									.aggregations("1",
											sub -> sub
													.dateHistogram(dh -> dh.field("@timestamp")
															.fixedInterval(fi -> fi.time(intervalString))
															.timeZone(Common.TIME_ZONE)
															.extendedBounds(eb -> eb
																	.min(FieldDateMath
																			.of(f -> f.expr(start.toString())))
																	.max(FieldDateMath
																			.of(f -> f.expr(end.toString())))))
													.aggregations("2", m -> m.avg(avg -> avg.field(usedField)))
													.aggregations("3", m -> m.max(max -> max.field(capacityField))))),
					Void.class);

			return processNodeFilesystemResponse(response, start, end, intervalString);

		} catch (Exception e) {
			log.warn("Error fetching node filesystem metrics with field {}: {}", nodeField, e.getMessage());
			return new HashMap<>();
		}
	}

	private Map<String, List<Map<String, Object>>> processNodeFilesystemResponse(SearchResponse<Void> response,
			Instant start, Instant end, String interval) {

		Map<String, List<Map<String, Object>>> rawDataByNode = new HashMap<>();

		if (response == null || response.aggregations() == null || !response.aggregations().containsKey("0")) {
			return rawDataByNode;
		}

		StringTermsAggregate nodeTerms = response.aggregations().get("0").sterms();

		for (StringTermsBucket nodeBucket : nodeTerms.buckets().array()) {

			String nodeName = nodeBucket.key().stringValue();
			if (!nodeBucket.aggregations().containsKey("1")) {
				continue;
			}
			DateHistogramAggregate histogram = nodeBucket.aggregations().get("1").dateHistogram();

			for (DateHistogramBucket timeBucket : histogram.buckets().array()) {

				long epochMillis = timeBucket.key();
				String timeBucketKey = Common.dateTimeFormatter.format(
						ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.of(Common.TIME_ZONE)));

				timeBucketKey = Common.formatTime(timeBucketKey, interval);

				double usedBytes = 0.0;
				if (timeBucket.aggregations().containsKey("2") && timeBucket.aggregations().get("2").isAvg()
						&& timeBucket.aggregations().get("2").avg() != null) {
					usedBytes = timeBucket.aggregations().get("2").avg().value();
				}

				double capacityBytes = 0.0;
				if (timeBucket.aggregations().containsKey("3") && timeBucket.aggregations().get("3").isMax()
						&& timeBucket.aggregations().get("3").max() != null) {
					capacityBytes = timeBucket.aggregations().get("3").max().value();
				}

				if (Double.isNaN(usedBytes) || Double.isInfinite(usedBytes)) {
					usedBytes = 0.0;
				}
				if (Double.isNaN(capacityBytes) || Double.isInfinite(capacityBytes)) {
					capacityBytes = 0.0;
				}

				// bytes → GB
				double usedGb = usedBytes / (1024d * 1024d * 1024d);
				double capacityGb = capacityBytes / (1024d * 1024d * 1024d);

				// filesystem usage %
				double usagePct = capacityGb > 0 ? (usedGb / capacityGb) * 100 : 0.0;
				usagePct = Math.round(usagePct * 100.0) / 100.0;

				Map<String, Object> dataPoint = new HashMap<>();
				dataPoint.put("time_bucket", timeBucketKey);
				if (timeBucket.docCount() == 0) {
					dataPoint.put("filesystem_used_gb", null);
					dataPoint.put("filesystem_capacity_gb", null);
					dataPoint.put("filesystem_usage_pct", null);
				} else {
					dataPoint.put("filesystem_used_gb", usedGb);
					dataPoint.put("filesystem_capacity_gb", capacityGb);
					dataPoint.put("filesystem_usage_pct", usagePct);
				}

				rawDataByNode.computeIfAbsent(nodeName, k -> new ArrayList<>()).add(dataPoint);
			}
		}

		return fillMissingBucketsForNodeFilesystemResponse(rawDataByNode, start, end, interval);
	}

	private Map<String, List<Map<String, Object>>> fillMissingBucketsForNodeFilesystemResponse(
			Map<String, List<Map<String, Object>>> rawDataByNode, Instant start, Instant end, String interval) {

		Map<String, List<Map<String, Object>>> finalResult = new HashMap<>();

		for (Map.Entry<String, List<Map<String, Object>>> entry : rawDataByNode.entrySet()) {

			List<Map<String, Object>> filled = Common.fillMissingBuckets(entry.getValue(), start, end, interval);

			for (Map<String, Object> point : filled) {
				point.putIfAbsent("filesystem_used_gb", null);
				point.putIfAbsent("filesystem_capacity_gb", null);
				point.putIfAbsent("filesystem_usage_pct", null);
			}

			finalResult.put(entry.getKey(), filled);
		}

		return sortNodesByLastBucketValue(finalResult, "filesystem_usage_pct", interval);
	}

	private Map<String, List<Map<String, Object>>> getNodeFilesystemInodeMetrics(String hostName, String startTimeStr,
			String endTimeStr, String usedField, String capacityField) throws IOException {

		Instant start = Common.parseInstant(startTimeStr);
		Instant end = Common.parseInstant(endTimeStr);
		Duration duration = Duration.between(start, end);
		String intervalString = Common.getInterval(duration);

		// 1. Try keyword field first
		Map<String, List<Map<String, Object>>> result = executeNodeFilesystemInodeMetrics(hostName, start, end,
				intervalString, usedField, capacityField, "kubernetes.node.name.keyword");
		if (result != null && !result.isEmpty()) {
			return result;
		}

		// 2. Fallback to base field
		return executeNodeFilesystemInodeMetrics(hostName, start, end, intervalString, usedField, capacityField,
				"kubernetes.node.name");
	}

	private Map<String, List<Map<String, Object>>> executeNodeFilesystemInodeMetrics(String hostName, Instant start,
			Instant end, String intervalString, String usedField, String capacityField, String nodeField) {

		try {
			SearchResponse<Void> response = client.search(
					s -> s.index(getIndex()).size(0).query(q -> q.bool(b -> {
						applyHostFilter(b, hostName);
						b.filter(f -> f.bool(bb -> bb.minimumShouldMatch("1")
								.should(sh -> sh.matchPhrase(m -> m.field("data_stream.dataset").query("kubernetes.node")))
								.should(sh -> sh.matchPhrase(m -> m.field("event.dataset").query("kubernetes.node")))
								.should(sh -> sh.term(t -> t.field("data_stream.dataset").value("kubernetes.node")))
								.should(sh -> sh.term(t -> t.field("event.dataset").value("kubernetes.node")))
								.should(sh -> sh.exists(e -> e.field(usedField)))));
						b.filter(f -> f.range(r -> r.date(d -> d.field("@timestamp").gte(start.toString())
								.lte(end.toString()).format("strict_date_optional_time"))));
						return b;
					}))
							.aggregations("0", a -> a
									.terms(t -> t.field(nodeField).size(10)
											.order(List.of(NamedValue.of("_key", SortOrder.Asc))))
									.aggregations("1",
											sub -> sub
													.dateHistogram(dh -> dh.field("@timestamp")
															.fixedInterval(fi -> fi.time(intervalString))
															.timeZone(Common.TIME_ZONE)
															.extendedBounds(eb -> eb
																	.min(FieldDateMath
																			.of(f -> f.expr(start.toString())))
																	.max(FieldDateMath
																			.of(f -> f.expr(end.toString())))))
													.aggregations("2", m -> m.avg(avg -> avg.field(usedField)))
													.aggregations("3", m -> m.max(max -> max.field(capacityField))))),
					Void.class);

			return processNodeFilesystemInodeResponse(response, start, end, intervalString);

		} catch (Exception e) {
			log.warn("Error fetching node filesystem inode metrics with field {}: {}", nodeField, e.getMessage());
			return new HashMap<>();
		}
	}

	private Map<String, List<Map<String, Object>>> processNodeFilesystemInodeResponse(SearchResponse<Void> response,
			Instant start, Instant end, String interval) {

		Map<String, List<Map<String, Object>>> rawDataByNode = new HashMap<>();

		if (response == null || response.aggregations() == null || !response.aggregations().containsKey("0")) {
			return rawDataByNode;
		}

		StringTermsAggregate nodeTerms = response.aggregations().get("0").sterms();

		for (StringTermsBucket nodeBucket : nodeTerms.buckets().array()) {

			String nodeName = nodeBucket.key().stringValue();
			if (!nodeBucket.aggregations().containsKey("1")) {
				continue;
			}
			DateHistogramAggregate histogram = nodeBucket.aggregations().get("1").dateHistogram();

			for (DateHistogramBucket timeBucket : histogram.buckets().array()) {

				long epochMillis = timeBucket.key();
				String timeBucketKey = Common.dateTimeFormatter.format(
						ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.of(Common.TIME_ZONE)));

				timeBucketKey = Common.formatTime(timeBucketKey, interval);

				double usedInodes = 0.0;
				if (timeBucket.aggregations().containsKey("2") && timeBucket.aggregations().get("2").isAvg()
						&& timeBucket.aggregations().get("2").avg() != null) {
					usedInodes = timeBucket.aggregations().get("2").avg().value();
				}

				double totalInodes = 0.0;
				if (timeBucket.aggregations().containsKey("3") && timeBucket.aggregations().get("3").isMax()
						&& timeBucket.aggregations().get("3").max() != null) {
					totalInodes = timeBucket.aggregations().get("3").max().value();
				}

				if (Double.isNaN(usedInodes) || Double.isInfinite(usedInodes)) {
					usedInodes = 0.0;
				}
				if (Double.isNaN(totalInodes) || Double.isInfinite(totalInodes)) {
					totalInodes = 0.0;
				}

				// inode usage %
				double inodePct = totalInodes > 0 ? (usedInodes / totalInodes) * 100 : 0.0;
				inodePct = Math.round(inodePct * 100.0) / 100.0;

				Map<String, Object> dataPoint = new HashMap<>();
				dataPoint.put("time_bucket", timeBucketKey);
				if (timeBucket.docCount() == 0) {
					dataPoint.put("inodes_used", null);
					dataPoint.put("inodes_total", null);
					dataPoint.put("inode_usage_pct", null);
				} else {
					dataPoint.put("inodes_used", usedInodes);
					dataPoint.put("inodes_total", totalInodes);
					dataPoint.put("inode_usage_pct", inodePct);
				}

				rawDataByNode.computeIfAbsent(nodeName, k -> new ArrayList<>()).add(dataPoint);
			}
		}

		return fillMissingBucketsForNodeFilesystemInodeResponse(rawDataByNode, start, end, interval);
	}

	private Map<String, List<Map<String, Object>>> fillMissingBucketsForNodeFilesystemInodeResponse(
			Map<String, List<Map<String, Object>>> rawDataByNode, Instant start, Instant end, String interval) {

		Map<String, List<Map<String, Object>>> finalResult = new HashMap<>();

		for (Map.Entry<String, List<Map<String, Object>>> entry : rawDataByNode.entrySet()) {

			List<Map<String, Object>> filled = Common.fillMissingBuckets(entry.getValue(), start, end, interval);

			for (Map<String, Object> point : filled) {
				point.putIfAbsent("inodes_used", null);
				point.putIfAbsent("inodes_total", null);
				point.putIfAbsent("inode_usage_pct", null);
			}

			finalResult.put(entry.getKey(), filled);
		}

		return sortNodesByLastBucketValue(finalResult, "inode_usage_pct", interval);
	}

	// ---------------------------------------------------------------------

	private Map<String, Map<String, Object>> fetchNodeMetadata(String startTimeStr, String endTimeStr, String hostName)
			throws IOException {

		Instant start = Common.parseInstant(startTimeStr);
		Instant end = Common.parseInstant(endTimeStr);

		// 1. Try keyword node name with keyword top_metrics fields (prevents fielddata disabled on text fields)
		Map<String, Map<String, Object>> result = executeFetchNodeMetadata(start, end, hostName,
				"kubernetes.node.name.keyword", true);
		if (result != null && !result.isEmpty()) {
			return result;
		}

		// 2. Fallback to base node name with keyword top_metrics fields
		result = executeFetchNodeMetadata(start, end, hostName, "kubernetes.node.name", true);
		if (result != null && !result.isEmpty()) {
			return result;
		}

		// 3. Fallback without keyword suffix on top_metrics fields
		result = executeFetchNodeMetadata(start, end, hostName, "kubernetes.node.name.keyword", false);
		if (result != null && !result.isEmpty()) {
			return result;
		}

		return executeFetchNodeMetadata(start, end, hostName, "kubernetes.node.name", false);
	}

	private Map<String, Map<String, Object>> executeFetchNodeMetadata(Instant start, Instant end, String hostName,
			String nodeField, boolean useKeywordSuffix) {

		try {
			String archMetric = useKeywordSuffix ? "kubernetes.labels.kubernetes_io/arch.keyword" : "kubernetes.labels.kubernetes_io/arch";
			String osMetric = useKeywordSuffix ? "kubernetes.labels.kubernetes_io/os.keyword" : "kubernetes.labels.kubernetes_io/os";
			String hostMetric = useKeywordSuffix ? "kubernetes.labels.kubernetes_io/hostname.keyword" : "kubernetes.labels.kubernetes_io/hostname";
			String readyMetric = useKeywordSuffix ? "kubernetes.node.status.ready.keyword" : "kubernetes.node.status.ready";
			String diskMetric = useKeywordSuffix ? "kubernetes.node.status.disk_pressure.keyword" : "kubernetes.node.status.disk_pressure";
			String memMetric = useKeywordSuffix ? "kubernetes.node.status.memory_pressure.keyword" : "kubernetes.node.status.memory_pressure";

			SearchResponse<Void> response = client.search(s -> s.index(getIndex()).size(0).query(q -> q.bool(b -> {
				applyHostFilter(b, hostName);
				b.filter(f -> f.bool(bb -> bb.minimumShouldMatch("1")
						.should(sh -> sh.matchPhrase(mp -> mp.field("data_stream.dataset").query("kubernetes.node")))
						.should(sh -> sh.matchPhrase(mp -> mp.field("event.dataset").query("kubernetes.node")))
						.should(sh -> sh.term(t -> t.field("data_stream.dataset").value("kubernetes.node")))
						.should(sh -> sh.term(t -> t.field("event.dataset").value("kubernetes.node")))
						.should(sh -> sh.matchPhrase(mp -> mp.field("data_stream.dataset").query("kubernetes.state_node")))
						.should(sh -> sh.matchPhrase(mp -> mp.field("event.dataset").query("kubernetes.state_node")))
						.should(sh -> sh.term(t -> t.field("data_stream.dataset").value("kubernetes.state_node")))
						.should(sh -> sh.term(t -> t.field("event.dataset").value("kubernetes.state_node")))));
				b.filter(f -> f.range(r -> r.date(d -> d.field("@timestamp").gte(start.toString())
						.lte(end.toString()).format("strict_date_optional_time"))));
				return b;
			})).aggregations("nodes", a -> a.terms(t -> t.field(nodeField).size(10))
					.aggregations("arch", buildTopMetricAgg("kubernetes.labels.kubernetes_io/arch", archMetric))
					.aggregations("os", buildTopMetricAgg("kubernetes.labels.kubernetes_io/os", osMetric))
					.aggregations("hostname", buildTopMetricAgg("kubernetes.labels.kubernetes_io/hostname", hostMetric))
					.aggregations("ready", buildTopMetricAgg("kubernetes.node.status.ready", readyMetric))
					.aggregations("unschedulable", buildTopMetricAgg("kubernetes.node.status.unschedulable", "kubernetes.node.status.unschedulable"))
					.aggregations("disk_pressure", buildTopMetricAgg("kubernetes.node.status.disk_pressure", diskMetric))
					.aggregations("memory_pressure",
							buildTopMetricAgg("kubernetes.node.status.memory_pressure", memMetric))),
					Void.class);

			return parseNodeMetadataResponse(response);

		} catch (Exception e) {
			log.warn("Error fetching node metadata with field {}: {}", nodeField, e.getMessage());
			return new HashMap<>();
		}
	}

	private Aggregation buildTopMetricAgg(String existField, String metricField) {
		return Aggregation.of(a -> a.filter(f -> f.exists(e -> e.field(existField))).aggregations("metric",
				m -> m.topMetrics(tm -> tm.metrics(mm -> mm.field(metricField)).size(1)
						.sort(s -> s.field(sf -> sf.field("@timestamp").order(SortOrder.Desc))))));
	}

	private Map<String, Map<String, Object>> parseNodeMetadataResponse(SearchResponse<Void> response) {

		Map<String, Map<String, Object>> result = new HashMap<>();

		if (response == null || response.aggregations() == null || !response.aggregations().containsKey("nodes")) {
			return result;
		}

		StringTermsAggregate nodesAgg = response.aggregations().get("nodes").sterms();

		for (StringTermsBucket bucket : nodesAgg.buckets().array()) {

			Map<String, Object> node = new HashMap<>();

			node.put("arch", extractMetric(bucket, "arch"));
			node.put("os", extractMetric(bucket, "os"));
			node.put("hostname", extractMetric(bucket, "hostname"));
			node.put("ready", extractMetric(bucket, "ready"));
			node.put("unschedulable", extractMetric(bucket, "unschedulable"));
			node.put("disk_pressure", extractMetric(bucket, "disk_pressure"));
			node.put("memory_pressure", extractMetric(bucket, "memory_pressure"));

			result.put(bucket.key().stringValue(), node);
		}

		return result;
	}

	private Object extractMetric(StringTermsBucket bucket, String aggName) {

		if (!bucket.aggregations().containsKey(aggName)) {
			return null;
		}

		FilterAggregate filterAgg = bucket.aggregations().get(aggName).filter();
		if (!filterAgg.aggregations().containsKey("metric")) {
			return null;
		}

		TopMetricsAggregate topMetrics = filterAgg.aggregations().get("metric").topMetrics();

		if (topMetrics.top().isEmpty()) {
			return null;
		}

		if (topMetrics.top().get(0).metrics().isEmpty()) {
			return null;
		}

		FieldValue value = topMetrics.top().get(0).metrics().values().iterator().next();

		if (value.isString()) {
			return value.stringValue();
		}
		if (value.isBoolean()) {
			return value.booleanValue();
		}
		if (value.isLong()) {
			return value.longValue();
		}
		if (value.isDouble()) {
			return value.doubleValue();
		}

		return null;
	}

	private Map<String, Map<String, Object>> fetchNodePodSummary(String hostName, String startTimeStr,
			String endTimeStr) throws IOException {

		Instant start = Common.parseInstant(startTimeStr);
		Instant end = Common.parseInstant(endTimeStr);

		// 1. Try keyword field first
		Map<String, Map<String, Object>> result = executeFetchNodePodSummary(hostName, start, end,
				"kubernetes.node.name.keyword", "kubernetes.pod.name.keyword");
		if (result != null && !result.isEmpty()) {
			return result;
		}

		// 2. Fallback to base field
		return executeFetchNodePodSummary(hostName, start, end, "kubernetes.node.name", "kubernetes.pod.name");
	}

	private Map<String, Map<String, Object>> executeFetchNodePodSummary(String hostName, Instant start, Instant end,
			String nodeField, String podField) {

		try {
			SearchResponse<Void> response = client.search(s -> s.index(getIndex()).size(0).query(q -> q.bool(b -> {
				applyHostFilter(b, hostName);
				b.filter(f -> f.bool(bb -> bb.minimumShouldMatch("1")
						.should(sh -> sh.matchPhrase(mp -> mp.field("data_stream.dataset").query("kubernetes.pod")))
						.should(sh -> sh.matchPhrase(mp -> mp.field("event.dataset").query("kubernetes.pod")))
						.should(sh -> sh.term(t -> t.field("data_stream.dataset").value("kubernetes.pod")))
						.should(sh -> sh.term(t -> t.field("event.dataset").value("kubernetes.pod")))
						.should(sh -> sh.matchPhrase(
								mp -> mp.field("data_stream.dataset").query("kubernetes.state_node")))
						.should(sh -> sh.matchPhrase(
								mp -> mp.field("event.dataset").query("kubernetes.state_node")))
						.should(sh -> sh.term(t -> t.field("data_stream.dataset").value("kubernetes.state_node")))
						.should(sh -> sh.term(t -> t.field("event.dataset").value("kubernetes.state_node")))));
				b.filter(f -> f.range(r -> r.date(d -> d.field("@timestamp").gte(start.toString())
						.lte(end.toString()).format("strict_date_optional_time"))));
				return b;
			})).aggregations("nodes",
					a -> a.terms(t -> t.field(nodeField).size(10))
							.aggregations("pods_running",
									agg -> agg.cardinality(c -> c.field(podField)))
							.aggregations("pods_allocatable",
									buildTopMetricAgg("kubernetes.node.pod.allocatable.total", "kubernetes.node.pod.allocatable.total"))),
					Void.class);

			return parseNodePodSummaryResponse(response);

		} catch (Exception e) {
			log.warn("Error fetching node pod summary with fields {}/{}: {}", nodeField, podField, e.getMessage());
			return new HashMap<>();
		}
	}

	private Map<String, Map<String, Object>> parseNodePodSummaryResponse(SearchResponse<Void> response) {

		Map<String, Map<String, Object>> result = new HashMap<>();

		if (response == null || response.aggregations() == null || !response.aggregations().containsKey("nodes")) {
			return result;
		}

		StringTermsAggregate nodesAgg = response.aggregations().get("nodes").sterms();

		for (StringTermsBucket bucket : nodesAgg.buckets().array()) {

			long runningPods = 0L;
			long allocatablePods = 0L;

			if (bucket.aggregations().containsKey("pods_running") && bucket.aggregations().get("pods_running").isCardinality()) {
				CardinalityAggregate cardinality = bucket.aggregations().get("pods_running").cardinality();
				runningPods = cardinality.value();
			}

			allocatablePods = extractLongMetric(bucket, "pods_allocatable");

			double usagePct = allocatablePods > 0 ? (runningPods * 100.0) / allocatablePods : 0.0;

			usagePct = Math.round(usagePct * 100.0) / 100.0;

			Map<String, Object> node = new HashMap<>();
			node.put("pods_running", runningPods);
			node.put("pods_allocatable", allocatablePods);
			node.put("pods_usage_pct", usagePct);

			result.put(bucket.key().stringValue(), node);
		}

		return result;
	}

	private long extractLongMetric(StringTermsBucket bucket, String aggName) {

		if (!bucket.aggregations().containsKey(aggName)) {
			return 0L;
		}

		FilterAggregate filterAgg = bucket.aggregations().get(aggName).filter();
		if (!filterAgg.aggregations().containsKey("metric")) {
			return 0L;
		}

		TopMetricsAggregate topMetrics = filterAgg.aggregations().get("metric").topMetrics();

		if (topMetrics.top().isEmpty()) {
			return 0L;
		}

		if (topMetrics.top().get(0).metrics().isEmpty()) {
			return 0L;
		}

		FieldValue value = topMetrics.top().get(0).metrics().values().iterator().next();

		if (value.isLong()) {
			return value.longValue();
		}
		if (value.isDouble()) {
			return (long) value.doubleValue();
		}

		return 0L;
	}

	private Map<String, List<Map<String, Object>>> sortNodesByLastBucketValue(
			Map<String, List<Map<String, Object>>> finalResult, String responseKey, String interval) {
		List<Map.Entry<String, List<Map<String, Object>>>> entryList = new ArrayList<>(finalResult.entrySet());
		entryList.sort((e1, e2) -> {
			double val1 = getSortingBucketValue(e1.getValue(), responseKey, interval);
			double val2 = getSortingBucketValue(e2.getValue(), responseKey, interval);
			return Double.compare(val2, val1);
		});

		Map<String, List<Map<String, Object>>> sortedResult = new java.util.LinkedHashMap<>();
		for (Map.Entry<String, List<Map<String, Object>>> entry : entryList) {
			sortedResult.put(entry.getKey(), entry.getValue());
		}

		return sortedResult;
	}

	private double getSortingBucketValue(List<Map<String, Object>> data, String responseKey, String interval) {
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

}
