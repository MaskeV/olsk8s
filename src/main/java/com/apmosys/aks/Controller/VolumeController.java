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

import com.apmosys.aks.Service.VolumeService;
import com.apmosys.aks.Utils.Common;

import lombok.RequiredArgsConstructor;

@RestController
@CrossOrigin(origins = "*")
@RequestMapping("/api/k8s/volumes")
@RequiredArgsConstructor
public class VolumeController {

	private final VolumeService volumeService;
	private Logger logger = LoggerFactory.getLogger(VolumeController.class);

	@PostMapping("/usage")
	public ResponseEntity<List<Map<String, Object>>> getVolumeUsagePerPod(@RequestBody VolumeMetricsRequest request) {

		try {
			if (!Common.validateStAndEt(request.getSt(), request.getEt())) {
				return ResponseEntity.badRequest().build();
			}

			List<Map<String, Object>> data = volumeService.getVolumeUsagePerPod(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(),
					request.getPodNames(), request.getVolumeNames());

			return ResponseEntity.ok(data);
		} catch (IOException e) {
			logger.error("Error fetching volume usage per pod: " + e.getMessage(), e);
			return ResponseEntity.internalServerError().build();
		}
	}

	@PostMapping("/file-inodes")
	public ResponseEntity<List<Map<String, Object>>> getVolumeInodesMetrics(@RequestBody VolumeMetricsRequest request) {

		try {
			if (!Common.validateStAndEt(request.getSt(), request.getEt())) {
				return ResponseEntity.badRequest().build();
			}

			List<Map<String, Object>> data = volumeService.getVolumeInodesMetrics(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(),
					request.getPodNames(), request.getVolumeNames());

			return ResponseEntity.ok(data);
		} catch (IOException e) {
			logger.error("Error fetching volume inodes metrics: " + e.getMessage(), e);
			return ResponseEntity.internalServerError().build();
		}
	}

	@PostMapping("/fs-info")
	public ResponseEntity<List<Map<String, Object>>> getVolumeFsInfo(@RequestBody VolumeMetricsRequest request) {

		try {
			if (!Common.validateStAndEt(request.getSt(), request.getEt())) {
				return ResponseEntity.badRequest().build();
			}

			List<Map<String, Object>> data = volumeService.getVolumeFsInfo(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(),
					request.getPodNames(), request.getVolumeNames());

			return ResponseEntity.ok(data);
		} catch (IOException e) {
			logger.error("Error fetching volume fs info: " + e.getMessage(), e);
			return ResponseEntity.internalServerError().build();
		}
	}

	@GetMapping("/unique")
	public ResponseEntity<List<Map<String, Object>>> getUniqueVolumes(
			@RequestParam("hostName") String hostName, @RequestParam("st") String st, @RequestParam("et") String et) {

		try {
			if (!Common.validateStAndEt(st, et)) {
				return ResponseEntity.badRequest().build();
			}

			List<Map<String, Object>> data = volumeService.getUniqueVolumes(hostName, st, et);

			return ResponseEntity.ok(data);
		} catch (IOException e) {
			logger.error("Error fetching unique volumes: " + e.getMessage(), e);
			return ResponseEntity.internalServerError().build();
		}
	}

	@lombok.Data
	public static class VolumeMetricsRequest {
		private String hostName;
		private String st;
		private String et;
		private String namespace;
		private List<String> podNames;
		private List<String> volumeNames;
	}

}
