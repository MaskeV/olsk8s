package com.apmosys.aks.Controller;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.apmosys.aks.Service.NodeMetricsService;
import com.apmosys.aks.Utils.InputFormatter;

import lombok.RequiredArgsConstructor;

@RestController
@RequiredArgsConstructor
@CrossOrigin(origins = "*")
@RequestMapping("/api/k8s/node")
public class NodeMetricsController {

	private final NodeMetricsService nodeMetricsService;

	@GetMapping("/cpu")
	public ResponseEntity<?> getNodeCpuMetrics(@RequestParam(value = "hostName") String hostName,
			@RequestParam("st") String st, @RequestParam("et") String et) {

		if (!InputFormatter.validateStAndEt(st, et)) {
			return ResponseEntity.badRequest().body("Invalid start time or end time format.");
		}

		try {
			Map<String, List<Map<String, Object>>> result = nodeMetricsService.getNodeCpuUsage(hostName, st, et);

			return ResponseEntity.ok(result);

		} catch (IllegalArgumentException e) {
			return ResponseEntity.badRequest().body(e.getMessage());

		} catch (IOException e) {
			return ResponseEntity.internalServerError().body("Error fetching node CPU metrics: " + e.getMessage());
		}
	}

	@GetMapping("/memory")
	public ResponseEntity<?> getNodeMemoryMetrics(@RequestParam("hostName") String hostName,
			@RequestParam("st") String st, @RequestParam("et") String et) {

		if (!InputFormatter.validateStAndEt(st, et)) {
			return ResponseEntity.badRequest().body("Invalid start time or end time format.");
		}

		try {
			return ResponseEntity.ok(nodeMetricsService.getNodeMemoryUsage(hostName, st, et));
		} catch (Exception e) {
			return ResponseEntity.internalServerError().body("Error fetching node memory metrics: " + e.getMessage());
		}
	}

	@GetMapping("/memory/workingset")
	public ResponseEntity<?> getNodeMemoryWorkingSet(@RequestParam("hostName") String hostName,
			@RequestParam("st") String st, @RequestParam("et") String et) {

		if (!InputFormatter.validateStAndEt(st, et)) {
			return ResponseEntity.badRequest().body("Invalid start time or end time format.");
		}

		try {
			return ResponseEntity.ok(nodeMetricsService.getNodeMemoryWorkingSet(hostName, st, et));
		} catch (Exception e) {
			return ResponseEntity.internalServerError()
					.body("Error fetching node memory working set metrics: " + e.getMessage());
		}
	}

	@GetMapping("/network/rx")
	public ResponseEntity<?> getNodeNetworkRx(@RequestParam("hostName") String hostName, @RequestParam("st") String st,
			@RequestParam("et") String et) {

		if (!InputFormatter.validateStAndEt(st, et)) {
			return ResponseEntity.badRequest().body("Invalid start time or end time format.");
		}

		try {
			return ResponseEntity.ok(nodeMetricsService.getNodeNetworkRx(hostName, st, et));
		} catch (Exception e) {
			return ResponseEntity.internalServerError()
					.body("Error fetching node network RX metrics: " + e.getMessage());
		}
	}

	@GetMapping("/network/tx")
	public ResponseEntity<?> getNodeNetworkTx(@RequestParam("hostName") String hostName, @RequestParam("st") String st,
			@RequestParam("et") String et) {

		if (!InputFormatter.validateStAndEt(st, et)) {
			return ResponseEntity.badRequest().body("Invalid start time or end time format.");
		}

		try {
			return ResponseEntity.ok(nodeMetricsService.getNodeNetworkTx(hostName, st, et));
		} catch (Exception e) {
			return ResponseEntity.internalServerError()
					.body("Error fetching node network RX metrics: " + e.getMessage());
		}
	}

	@GetMapping("/filesystem")
	public ResponseEntity<?> getNodeFilesystemMetrics(@RequestParam("hostName") String hostName,
			@RequestParam("st") String st, @RequestParam("et") String et) {

		if (!InputFormatter.validateStAndEt(st, et)) {
			return ResponseEntity.badRequest().body("Invalid start time or end time format.");
		}

		try {
			return ResponseEntity.ok(nodeMetricsService.getNodeFilesystemUsage(hostName, st, et));
		} catch (Exception e) {
			return ResponseEntity.internalServerError()
					.body("Error fetching node filesystem metrics: " + e.getMessage());
		}
	}

	@GetMapping("/filesystem/inodes")
	public ResponseEntity<?> getNodeFilesystemInodeMetrics(@RequestParam("hostName") String hostName,
			@RequestParam("st") String st, @RequestParam("et") String et) {

		if (!InputFormatter.validateStAndEt(st, et)) {
			return ResponseEntity.badRequest().body("Invalid start time or end time format.");
		}

		try {
			return ResponseEntity.ok(nodeMetricsService.getNodeFilesystemInodeUsage(hostName, st, et));
		} catch (Exception e) {
			return ResponseEntity.internalServerError()
					.body("Error fetching node filesystem inode metrics: " + e.getMessage());
		}
	}

	@GetMapping("/metadataNode")
	public ResponseEntity<?> getNodeMetadata(@RequestParam("hostName") String hostName, @RequestParam("st") String st,
			@RequestParam("et") String et) {

		if (!InputFormatter.validateStAndEt(st, et)) {
			return ResponseEntity.badRequest().body("Invalid start time or end time format");
		}

		try {
			return ResponseEntity.ok(nodeMetricsService.getNodeMetadata(st, et, hostName));
		} catch (Exception e) {
			return ResponseEntity.internalServerError().body("Error fetching node metadata: " + e.getMessage());
		}
	}

	@GetMapping("/podsAllocatedAllocatable")
	public ResponseEntity<?> getNodePodSummary(@RequestParam("hostName") String hostName, @RequestParam("st") String st,
			@RequestParam("et") String et) {

		if (!InputFormatter.validateStAndEt(st, et)) {
			return ResponseEntity.badRequest().body("Invalid start time or end time format");
		}

		try {
			return ResponseEntity.ok(nodeMetricsService.getNodePodSummary(hostName, st, et));
		} catch (Exception e) {
			return ResponseEntity.internalServerError().body("Error fetching node pod summary: " + e.getMessage());
		}
	}

}
