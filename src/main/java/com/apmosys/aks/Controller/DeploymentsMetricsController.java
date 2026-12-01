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

import com.apmosys.aks.Service.DeploymentsMetricsService;

import lombok.RequiredArgsConstructor;

@RestController
@CrossOrigin("*")
@RequestMapping("/api/k8s/deployment")
@RequiredArgsConstructor
public class DeploymentsMetricsController {

	private final DeploymentsMetricsService deploymentsMetricsService;

	@PostMapping("/replicasDesired")
	public ResponseEntity<Map<String, Map<String, Object>>> getDeploymentDesiredReplicas(@RequestBody DeploymentsMetricsRequest request) {

		try {
			Map<String, Map<String, Object>> response = deploymentsMetricsService.getDeploymentDesiredReplicas(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(), request.getDeploymentNames());

			return ResponseEntity.ok(response);

		} catch (IOException e) {
			throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR,
					"Failed to fetch deployment desired replicas", e);
		}
	}

	@PostMapping("/replicasAvailable")
	public ResponseEntity<Map<String, Map<String, Object>>> getDeploymentAvailableReplicas(@RequestBody DeploymentsMetricsRequest request) {

		try {
			Map<String, Map<String, Object>> response = deploymentsMetricsService.getDeploymentAvailableReplicas(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(), request.getDeploymentNames());

			return ResponseEntity.ok(response);

		} catch (IOException e) {
			throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR,
					"Failed to fetch deployment available replicas", e);
		}
	}

	@PostMapping("/replicasUnavailable")
	public ResponseEntity<Map<String, Map<String, Object>>> getDeploymentUnavailableReplicas(@RequestBody DeploymentsMetricsRequest request) {

		try {
			Map<String, Map<String, Object>> response = deploymentsMetricsService.getDeploymentUnavailableReplicas(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(), request.getDeploymentNames());

			return ResponseEntity.ok(response);

		} catch (IOException e) {
			throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR,
					"Failed to fetch deployment unavailable replicas", e);
		}
	}

	@PostMapping("/replicasUpdated")
	public ResponseEntity<Map<String, Map<String, Object>>> getDeploymentUpdatedReplicas(@RequestBody DeploymentsMetricsRequest request) {

		try {
			Map<String, Map<String, Object>> response = deploymentsMetricsService.getDeploymentUpdatedReplicas(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(), request.getDeploymentNames());

			return ResponseEntity.ok(response);

		} catch (IOException e) {
			throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR,
					"Failed to fetch deployment updated replicas", e);
		}
	}

	@PostMapping("/replicasSummary")
	public ResponseEntity<Map<String, Map<String, Object>>> getDeploymentReplicaSummary(@RequestBody DeploymentsMetricsRequest request) {

		try {
			Map<String, Map<String, Object>> response = deploymentsMetricsService.getDeploymentReplicaSummary(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(), request.getDeploymentNames());

			return ResponseEntity.ok(response);

		} catch (IOException e) {
			throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR,
					"Failed to fetch deployment replica summary", e);
		}
	}

	@GetMapping("/uniqueList")
	public ResponseEntity<Map<String, Object>> getUniqueDeploymentNames(
			@RequestParam("hostName") String hostName, @RequestParam("st") String st, @RequestParam("et") String et) {

		try {
			Map<String, Object> response = deploymentsMetricsService.getUniqueDeploymentNames(hostName, st, et);

			return ResponseEntity.ok(response);

		} catch (IOException e) {
			throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR,
					"Failed to fetch unique deployment names", e);
		}
	}

	@lombok.Data
	public static class DeploymentsMetricsRequest {
		private String hostName;
		private String st;
		private String et;
		private String namespace;
		private List<String> deploymentNames;
	}

}
