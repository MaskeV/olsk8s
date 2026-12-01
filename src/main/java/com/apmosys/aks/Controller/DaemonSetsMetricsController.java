package com.apmosys.aks.Controller;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import com.apmosys.aks.Service.DaemonSetsMetricsService;

import lombok.RequiredArgsConstructor;

@RestController
@CrossOrigin("*")
@RequestMapping("/api/k8s/daemonset")
@RequiredArgsConstructor
public class DaemonSetsMetricsController {

	private final DaemonSetsMetricsService daemonSetsMetricsService;

	@PostMapping("/replicasDesired")
	public ResponseEntity<Map<String, Map<String, Object>>> getDaemonSets(@RequestBody DaemonSetsMetricsRequest request) {

		try {
			Map<String, Map<String, Object>> response = daemonSetsMetricsService.getKubernetesDaemonSets(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(), request.getDaemonSetNames());

			return ResponseEntity.ok(response);

		} catch (IOException e) {
			throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR, "Failed to fetch kubernetes daemonsets",
					e);
		}
	}

	@PostMapping("/replicasAvailable")
	public ResponseEntity<Map<String, Map<String, Object>>> getDaemonSetsAvailable(@RequestBody DaemonSetsMetricsRequest request) {

		try {
			Map<String, Map<String, Object>> response = daemonSetsMetricsService.getKubernetesDaemonSetsAvailable(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(), request.getDaemonSetNames());

			return ResponseEntity.ok(response);

		} catch (IOException e) {
			throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR,
					"Failed to fetch kubernetes daemonsets available replicas", e);
		}
	}

	@PostMapping("/replicasUnavailable")
	public ResponseEntity<Map<String, Map<String, Object>>> getDaemonSetsUnavailable(@RequestBody DaemonSetsMetricsRequest request) {

		try {
			Map<String, Map<String, Object>> response = daemonSetsMetricsService.getKubernetesDaemonSetsUnavailable(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(), request.getDaemonSetNames());

			return ResponseEntity.ok(response);

		} catch (IOException e) {
			throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR,
					"Failed to fetch kubernetes daemonsets unavailable replicas", e);
		}
	}

	@PostMapping("/replicasReady")
	public ResponseEntity<Map<String, Map<String, Object>>> getDaemonSetsReady(@RequestBody DaemonSetsMetricsRequest request) {

		try {
			Map<String, Map<String, Object>> response = daemonSetsMetricsService.getKubernetesDaemonSetsReady(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(), request.getDaemonSetNames());

			return ResponseEntity.ok(response);

		} catch (IOException e) {
			throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR,
					"Failed to fetch kubernetes daemonsets ready replicas", e);
		}
	}

	@PostMapping("/replicasSummary")
	public ResponseEntity<Map<String, Map<String, Object>>> getDaemonSetsReplicaSummary(@RequestBody DaemonSetsMetricsRequest request) {

		try {
			Map<String, Map<String, Object>> response = daemonSetsMetricsService.getDaemonSetReplicaSummary(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(), request.getDaemonSetNames());

			return ResponseEntity.ok(response);

		} catch (IOException e) {
			throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR,
					"Failed to fetch daemonset replica summary", e);
		}
	}

	@GetMapping("/uniqueList")
	public ResponseEntity<Map<String, Object>> getUniqueDaemonSets(
			@RequestParam("hostName") String hostName, @RequestParam("st") String st, @RequestParam("et") String et) {

		try {
			Map<String, Object> response = daemonSetsMetricsService.getUniqueDaemonSetNames(hostName, st, et);

			return ResponseEntity.ok(response);

		} catch (IOException e) {
			throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR,
					"Failed to fetch unique daemonset names", e);
		}
	}

	@lombok.Data
	public static class DaemonSetsMetricsRequest {
		private String hostName;
		private String st;
		private String et;
		private String namespace;
		private List<String> daemonSetNames;
	}

}
