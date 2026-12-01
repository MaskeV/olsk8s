package com.apmosys.aks.Controller;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import com.apmosys.aks.Service.PVPVCMetricsService;

import lombok.RequiredArgsConstructor;

@RestController
@CrossOrigin("*")
@RequestMapping("/api/k8s/pvpvc")
@RequiredArgsConstructor
public class PVPVCMetricsController {

	private final PVPVCMetricsService pvpvcMetricsService;

	@PostMapping("/volumesInformation")
	public ResponseEntity<Map<String, Map<String, Object>>> getPersistentVolumeSummary(@RequestBody PVPVCMetricsRequest request) {

		try {
			Map<String, Map<String, Object>> response = pvpvcMetricsService.getPersistentVolumeSummary(
					request.getHostName(), request.getSt(), request.getEt(), request.getPersistentVolumeNames(),
					request.getPersistentVolumeClaimNames());

			return ResponseEntity.ok(response);

		} catch (IOException e) {
			throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR,
					"Failed to fetch persistent volume summary", e);
		}
	}

	@PostMapping("/volumesClaimsInformation")
	public ResponseEntity<Map<String, Map<String, Object>>> getPersistentVolumeClaimSummary(@RequestBody PVPVCMetricsRequest request) {

		try {
			Map<String, Map<String, Object>> response = pvpvcMetricsService.getPersistentVolumeClaimSummary(
					request.getHostName(), request.getSt(), request.getEt(), request.getPersistentVolumeClaimNames(),
					request.getPersistentVolumeNames());

			return ResponseEntity.ok(response);

		} catch (IOException e) {
			throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR,
					"Failed to fetch persistent volume claim summary", e);
		}
	}

	@lombok.Data
	public static class PVPVCMetricsRequest {
		private String hostName;
		private String st;
		private String et;
		private List<String> persistentVolumeNames;
		private List<String> persistentVolumeClaimNames;
	}

}
