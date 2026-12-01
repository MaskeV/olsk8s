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

import com.apmosys.aks.Service.ServicesMetricsService;

import lombok.RequiredArgsConstructor;

@RestController
@CrossOrigin("*")
@RequestMapping("/api/k8s/service")
@RequiredArgsConstructor
public class ServicesMetricsController {

	private final ServicesMetricsService servicesMetricsService;

	@PostMapping("/servicesMetaData")
	public ResponseEntity<Map<String, Map<String, Object>>> getKubernetesServices(@RequestBody ServicesMetricsRequest request) {

		try {
			Map<String, Map<String, Object>> response = servicesMetricsService.getKubernetesServices(
					request.getHostName(), request.getSt(), request.getEt(), request.getNamespace(), request.getServiceNames());

			return ResponseEntity.ok(response);

		} catch (IOException e) {
			throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR, "Failed to fetch kubernetes services", e);
		}
	}

	@GetMapping("/uniqueList")
	public ResponseEntity<Map<String, Object>> getUniqueServices(
			@RequestParam("hostName") String hostName, @RequestParam("st") String st, @RequestParam("et") String et) {

		try {
			Map<String, Object> response = servicesMetricsService.getUniqueServiceNames(hostName, st, et);

			return ResponseEntity.ok(response);

		} catch (IOException e) {
			throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR,
					"Failed to fetch unique service names", e);
		}
	}

	@lombok.Data
	public static class ServicesMetricsRequest {
		private String hostName;
		private String st;
		private String et;
		private String namespace;
		private List<String> serviceNames;
	}

}
