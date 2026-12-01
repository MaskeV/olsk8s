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

import com.apmosys.aks.Service.ApiserverMetricsService;
import com.apmosys.aks.Utils.InputFormatter;

import lombok.RequiredArgsConstructor;

@RestController
@CrossOrigin(origins = "*")
@RequestMapping("/api/k8s/apiserver")
@RequiredArgsConstructor
public class ApiserverMetricsController {

	private final ApiserverMetricsService apiServerMetricsService;

	public final String timezone = "Asia/Kolkata";

	@GetMapping("/request-rate")
	public ResponseEntity<?> getApiServerRequestRate(@RequestParam(value = "hostName") String hostName,
			@RequestParam("st") String st, @RequestParam("et") String et) {

		if (!InputFormatter.validateStAndEt(st, et)) {
			return ResponseEntity.badRequest().body("Invalid start time or end time format.");
		}

		try {
			Map<String, List<Map<String, Object>>> result = apiServerMetricsService.getApiServerRequestRate(st, et,
					hostName);
			return ResponseEntity.ok(result);
		} catch (IOException e) {
			return ResponseEntity.internalServerError()
					.body("Error fetching API server request rate: " + e.getMessage());
		} catch (IllegalArgumentException e) {
			return ResponseEntity.badRequest().body(e.getMessage());
		}
	}

	@GetMapping("/watch-events-size")
	public ResponseEntity<?> getWatchEventsSize(@RequestParam(value = "hostName") String hostName,
			@RequestParam("st") String st, @RequestParam("et") String et) {

		if (!InputFormatter.validateStAndEt(st, et)) {
			return ResponseEntity.badRequest().body("Invalid start time or end time format.");
		}

		try {
			Map<String, List<Map<String, Object>>> result = apiServerMetricsService.getApiServerWatchEventSizes(st, et,
					hostName);
			return ResponseEntity.ok(result);
		} catch (IOException e) {
			return ResponseEntity.internalServerError()
					.body("Error fetching API server request rate: " + e.getMessage());
		} catch (IllegalArgumentException e) {
			return ResponseEntity.badRequest().body(e.getMessage());
		}
	}

	@GetMapping("/rawApiServerMetrics")
	public ResponseEntity<?> getRawApiServerMetrics(@RequestParam String st, @RequestParam String et,
			@RequestParam String hostName) {
		try {
			Map<String, List<Map<String, Object>>> result = apiServerMetricsService.getApiServerMetricsRaw(st, et,
					hostName);
			return ResponseEntity.ok(result);
		} catch (IOException e) {
			return ResponseEntity.internalServerError().body("Error fetching API server metrics: " + e.getMessage());
		}
	}

	@GetMapping("/etcd-object-count")
	public ResponseEntity<List<Map<String, Object>>> getEtcdObjectCount(@RequestParam String st, @RequestParam String et,
			@RequestParam String hostName) throws IOException {

		List<Map<String, Object>> response = apiServerMetricsService.getApiServerEtcdObjectCount(st, et, hostName);

		return ResponseEntity.ok(response);
	}

}
