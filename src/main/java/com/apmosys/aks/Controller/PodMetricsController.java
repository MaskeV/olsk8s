package com.apmosys.aks.Controller;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.apmosys.aks.Service.PodMetricsService;
import com.apmosys.aks.Utils.Common;
import com.apmosys.aks.Utils.InputFormatter;

import lombok.RequiredArgsConstructor;

@RestController
@CrossOrigin(origins = "*")
@RequestMapping("/api/k8s/pod-metrics")
@RequiredArgsConstructor
public class PodMetricsController {

	private final PodMetricsService podMetricsService;
	private final Logger logger = LoggerFactory.getLogger(this.getClass());

	@PostMapping("/cpu")
	public ResponseEntity<?> getPodCpuMetrics(@RequestBody PodMetricsRequest request) {

		if (!InputFormatter.validateStAndEt(request.getSt(), request.getEt())) {
			return ResponseEntity.badRequest().body("Invalid start time or end time format.");
		}

		try {
			Map<String, List<Map<String, Object>>> result = podMetricsService.getPodCpuUsage(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(), request.getPodNames());

			return ResponseEntity.ok(result);

		} catch (IOException e) {
			return ResponseEntity.internalServerError().body("Error fetching metrics: " + e.getMessage());

		} catch (IllegalArgumentException e) {
			return ResponseEntity.badRequest().body(e.getMessage());
		}
	}

	@PostMapping("/memory")
	public ResponseEntity<?> getPodMemoryMetrics(@RequestBody PodMetricsRequest request) {

		if (!InputFormatter.validateStAndEt(request.getSt(), request.getEt())) {
			return ResponseEntity.badRequest().body("Invalid start time or end time format.");
		}

		try {
			Map<String, List<Map<String, Object>>> result = podMetricsService.getPodMemoryUsage(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(), request.getPodNames());
			return ResponseEntity.ok(result);
		} catch (IOException e) {
			return ResponseEntity.internalServerError().body("Error fetching metrics: " + e.getMessage());
		} catch (IllegalArgumentException e) {
			return ResponseEntity.badRequest().body(e.getMessage());
		}
	}

	@PostMapping("/cpu-limit")
	public ResponseEntity<?> getPodCpuLimitMetrics(@RequestBody PodMetricsRequest request) {

		if (!InputFormatter.validateStAndEt(request.getSt(), request.getEt())) {
			return ResponseEntity.badRequest().body("Invalid start time or end time format.");
		}

		try {
			Map<String, List<Map<String, Object>>> result = podMetricsService.getPodCpuLimitUsage(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(), request.getPodNames());

			return ResponseEntity.ok(result);
		} catch (IOException e) {
			return ResponseEntity.internalServerError().body("Error fetching metrics: " + e.getMessage());
		} catch (IllegalArgumentException e) {
			return ResponseEntity.badRequest().body(e.getMessage());
		}
	}

	@PostMapping("/memory-limit")
	public ResponseEntity<?> getPodMemoryLimitMetrics(@RequestBody PodMetricsRequest request) {

		if (!InputFormatter.validateStAndEt(request.getSt(), request.getEt())) {
			return ResponseEntity.badRequest().body("Invalid start time or end time format.");
		}

		try {
			Map<String, List<Map<String, Object>>> result = podMetricsService.getPodMemoryLimitUsage(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(), request.getPodNames());
			return ResponseEntity.ok(result);
		} catch (IOException e) {
			return ResponseEntity.internalServerError().body("Error fetching metrics: " + e.getMessage());
		} catch (IllegalArgumentException e) {
			return ResponseEntity.badRequest().body(e.getMessage());
		}
	}

	@PostMapping("/memory-working-set-limit")
	public ResponseEntity<?> getPodWorkingSetMemoryLimitMetrics(@RequestBody PodMetricsRequest request) {

		if (!InputFormatter.validateStAndEt(request.getSt(), request.getEt())) {
			return ResponseEntity.badRequest().body("Invalid start time or end time format.");
		}

		try {
			Map<String, List<Map<String, Object>>> result = podMetricsService.getPodWorkingSetMemoryLimitUsage(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(), request.getPodNames());
			return ResponseEntity.ok(result);
		} catch (IOException e) {
			return ResponseEntity.internalServerError().body("Error fetching metrics: " + e.getMessage());
		} catch (IllegalArgumentException e) {
			return ResponseEntity.badRequest().body(e.getMessage());
		}
	}

	@PostMapping("/network-tx")
	public ResponseEntity<?> getPodNetworkTxMetrics(@RequestBody PodMetricsRequest request) {

		if (!InputFormatter.validateStAndEt(request.getSt(), request.getEt())) {
			return ResponseEntity.badRequest().body("Invalid start time or end time format.");
		}

		try {
			Map<String, List<Map<String, Object>>> result = podMetricsService.getPodNetworkTxBytes(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(), request.getPodNames());

			return ResponseEntity.ok(result);
		} catch (IOException e) {
			return ResponseEntity.internalServerError().body("Error fetching metrics: " + e.getMessage());
		} catch (IllegalArgumentException e) {
			return ResponseEntity.badRequest().body(e.getMessage());
		}
	}

	@PostMapping("/network-rx")
	public ResponseEntity<?> getPodNetworkRxMetrics(@RequestBody PodMetricsRequest request) {

		if (!InputFormatter.validateStAndEt(request.getSt(), request.getEt())) {
			return ResponseEntity.badRequest().body("Invalid start time or end time format.");
		}

		try {
			Map<String, List<Map<String, Object>>> result = podMetricsService.getPodNetworkRxBytes(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(), request.getPodNames());
			return ResponseEntity.ok(result);
		} catch (IOException e) {
			return ResponseEntity.internalServerError().body("Error fetching metrics: " + e.getMessage());
		} catch (IllegalArgumentException e) {
			return ResponseEntity.badRequest().body(e.getMessage());
		}
	}

	@PostMapping("/status")
	public ResponseEntity<?> getPodStatusMetrics(@RequestBody PodMetricsRequest request) {

		if (!InputFormatter.validateStAndEt(request.getSt(), request.getEt())) {
			return ResponseEntity.badRequest().body("Invalid start time or end time format.");
		}

		try {
			List<Map<String, Object>> result = podMetricsService.getPodStatus(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(), request.getPodNames());

			return ResponseEntity.ok(result);
		} catch (IOException e) {
			return ResponseEntity.internalServerError().body("Error fetching metrics: " + e.getMessage());
		} catch (IllegalArgumentException e) {
			return ResponseEntity.badRequest().body(e.getMessage());
		}
	}

	@GetMapping("/status")
	public ResponseEntity<?> getPodStatusMetricsGet(
			@RequestParam("hostName") String hostName,
			@RequestParam("st") String st,
			@RequestParam("et") String et,
			@RequestParam(value = "namespace", required = false) String namespace,
			@RequestParam(value = "podNames", required = false) List<String> podNames) {

		if (!InputFormatter.validateStAndEt(st, et)) {
			return ResponseEntity.badRequest().body("Invalid start time or end time format.");
		}

		try {
			List<Map<String, Object>> result = podMetricsService.getPodStatus(
					hostName, st, et, namespace, podNames);

			return ResponseEntity.ok(result);
		} catch (IOException e) {
			return ResponseEntity.internalServerError().body("Error fetching metrics: " + e.getMessage());
		} catch (IllegalArgumentException e) {
			return ResponseEntity.badRequest().body(e.getMessage());
		}
	}

	@lombok.Data
	public static class PodMetricsRequest {
		private String hostName;
		private String st;
		private String et;
		private String namespace;
		private List<String> podNames;
	}

	@GetMapping("/unique")
	public ResponseEntity<List<Map<String, Object>>> getUniquePods(@RequestParam("hostName") String hostName,
			@RequestParam("st") String startTimeStr, @RequestParam("et") String endTimeStr) {
		try {
			if (!Common.validateStAndEt(startTimeStr, endTimeStr)) {
				return ResponseEntity.badRequest().build();
			}

			List<Map<String, Object>> data = podMetricsService.getUniquePods(hostName, startTimeStr, endTimeStr);

			return ResponseEntity.ok(data);
		} catch (IOException e) {
			logger.error("Error fetching unique pods: " + e.getMessage(), e);
			return ResponseEntity.internalServerError().build();
		}
	}
	
	@PostMapping("/allNodes/status")
	public ResponseEntity<?> getPodStatusMetricsAllNodes(
	        @RequestBody List<String> clusterAppIdList,
	        @RequestParam("st") String st,
	        @RequestParam("et") String et) {

	    if (!InputFormatter.validateStAndEt(st, et)) {
	        return ResponseEntity.badRequest().body("Invalid start time or end time format.");
	    }

	    try {
	    	
	        List<Map<String, Object>> result = podMetricsService.getAllPodMetrics(clusterAppIdList, st, et);
	        return ResponseEntity.ok(result);
	    } catch (IOException e) {
	        return ResponseEntity.internalServerError().body("Error fetching metrics: " + e.getMessage());
	    }
	}
}
