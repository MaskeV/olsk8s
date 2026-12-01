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

import com.apmosys.aks.Service.StatefulSetsMetricsService;

import lombok.RequiredArgsConstructor;

@RestController
@CrossOrigin("*")
@RequestMapping("/api/k8s/statefulset")
@RequiredArgsConstructor
public class StatefulSetsMetricsController {

	private final StatefulSetsMetricsService statefulSetsMetricsService;

	@PostMapping("/replicasObserved")
	public ResponseEntity<Map<String, Map<String, Object>>> getStatefulSetObservedReplicas(@RequestBody StatefulSetsMetricsRequest request) {

		try {
			Map<String, Map<String, Object>> response = statefulSetsMetricsService.getStatefulSetObservedReplicas(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(), request.getStatefulSetNames());

			return ResponseEntity.ok(response);

		} catch (IOException e) {
			throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR,
					"Failed to fetch statefulset observed replicas", e);
		}
	}

	@PostMapping("/replicasDesired")
	public ResponseEntity<Map<String, Map<String, Object>>> getStatefulSetDesiredReplicas(@RequestBody StatefulSetsMetricsRequest request) {

		try {
			Map<String, Map<String, Object>> response = statefulSetsMetricsService.getStatefulSetDesiredReplicas(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(), request.getStatefulSetNames());

			return ResponseEntity.ok(response);

		} catch (IOException e) {
			throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR,
					"Failed to fetch statefulset desired replicas", e);
		}
	}

	@PostMapping("/replicasReady")
	public ResponseEntity<Map<String, Map<String, Object>>> getStatefulSetReadyReplicas(@RequestBody StatefulSetsMetricsRequest request) {

		try {
			Map<String, Map<String, Object>> response = statefulSetsMetricsService.getStatefulSetReadyReplicas(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(), request.getStatefulSetNames());

			return ResponseEntity.ok(response);

		} catch (IOException e) {
			throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR,
					"Failed to fetch statefulset ready replicas", e);
		}
	}

	@PostMapping("/generationObserved")
	public ResponseEntity<Map<String, Map<String, Object>>> getStatefulSetObservedGeneration(@RequestBody StatefulSetsMetricsRequest request) {

		try {
			Map<String, Map<String, Object>> response = statefulSetsMetricsService.getStatefulSetObservedGeneration(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(), request.getStatefulSetNames());

			return ResponseEntity.ok(response);

		} catch (IOException e) {
			throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR,
					"Failed to fetch statefulset observed generation", e);
		}
	}

	@PostMapping("/generationDesired")
	public ResponseEntity<Map<String, Map<String, Object>>> getStatefulSetDesiredGeneration(@RequestBody StatefulSetsMetricsRequest request) {

		try {
			Map<String, Map<String, Object>> response = statefulSetsMetricsService.getStatefulSetDesiredGeneration(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(), request.getStatefulSetNames());

			return ResponseEntity.ok(response);

		} catch (IOException e) {
			throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR,
					"Failed to fetch statefulset desired generation", e);
		}
	}

	@PostMapping("/replicasSummary")
	public ResponseEntity<Map<String, Map<String, Object>>> getStatefulSetReplicaSummary(@RequestBody StatefulSetsMetricsRequest request) {

		try {
			Map<String, Map<String, Object>> response = statefulSetsMetricsService.getStatefulSetReplicaSummary(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(), request.getStatefulSetNames());

			return ResponseEntity.ok(response);

		} catch (IOException e) {
			throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR,
					"Failed to fetch statefulset replica summary", e);
		}
	}

	@GetMapping("/uniqueList")
	public ResponseEntity<Map<String, Object>> getUniqueStatefulSets(
			@RequestParam("hostName") String hostName, @RequestParam("st") String st, @RequestParam("et") String et) {

		try {
			Map<String, Object> response = statefulSetsMetricsService.getUniqueStatefulSetNames(hostName, st, et);

			return ResponseEntity.ok(response);

		} catch (IOException e) {
			throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR,
					"Failed to fetch unique statefulset names", e);
		}
	}

	@lombok.Data
	public static class StatefulSetsMetricsRequest {
		private String hostName;
		private String st;
		private String et;
		private String namespace;
		private List<String> statefulSetNames;
	}

}
