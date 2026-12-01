package com.apmosys.aks.Controller;

import java.util.List;
import java.util.Map;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.apmosys.aks.Service.ProxyService;
import com.apmosys.aks.Utils.Common;

import lombok.RequiredArgsConstructor;

@RestController
@CrossOrigin(origins = "*")
@RequestMapping("/api/k8s/proxy")
@RequiredArgsConstructor
public class ProxyController {

    private final ProxyService proxyService;

    @GetMapping("/network-latency")
    public ResponseEntity<?> getNetworkProgrammingLatency(
            @RequestParam(name = "hostName") String hostName,
            @RequestParam(name = "st") String startTimeStr,
            @RequestParam(name = "et") String endTimeStr) {
        try {
            if (startTimeStr != null && endTimeStr != null && !Common.validateStAndEt(startTimeStr, endTimeStr)) {
                return new ResponseEntity<>("Invalid start or end time", HttpStatus.BAD_REQUEST);
            }
            List<Map<String, Object>> result = proxyService.getNetworkProgrammingLatency(hostName, startTimeStr, endTimeStr);
            return new ResponseEntity<>(result, HttpStatus.OK);
        } catch (Exception e) {
            return new ResponseEntity<>("Error fetching proxy network latencies: " + e.getMessage(), HttpStatus.INTERNAL_SERVER_ERROR);
        }
    }

    @GetMapping("/sync-rules-latency")
    public ResponseEntity<?> getSyncProxyRulesLatency(
            @RequestParam(name = "hostName") String hostName,
            @RequestParam(name = "st") String startTimeStr,
            @RequestParam(name = "et") String endTimeStr) {
        try {
            if (startTimeStr != null && endTimeStr != null && !Common.validateStAndEt(startTimeStr, endTimeStr)) {
                return new ResponseEntity<>("Invalid start or end time", HttpStatus.BAD_REQUEST);
            }
            List<Map<String, Object>> result = proxyService.getSyncProxyRulesLatency(hostName, startTimeStr, endTimeStr);
            return new ResponseEntity<>(result, HttpStatus.OK);
        } catch (Exception e) {
            return new ResponseEntity<>("Error fetching sync proxy rules latencies: " + e.getMessage(), HttpStatus.INTERNAL_SERVER_ERROR);
        }
    }

    @GetMapping("/cpu-usage")
    public ResponseEntity<?> getProxyCpuUsage(
            @RequestParam(name = "hostName") String hostName,
            @RequestParam(name = "st") String startTimeStr,
            @RequestParam(name = "et") String endTimeStr) {
        try {
            if (startTimeStr != null && endTimeStr != null && !Common.validateStAndEt(startTimeStr, endTimeStr)) {
                return new ResponseEntity<>("Invalid start or end time", HttpStatus.BAD_REQUEST);
            }
            List<Map<String, Object>> result = proxyService.getProxyCpuUsage(hostName, startTimeStr, endTimeStr);
            return new ResponseEntity<>(result, HttpStatus.OK);
        } catch (Exception e) {
            return new ResponseEntity<>("Error fetching proxy cpu usage: " + e.getMessage(), HttpStatus.INTERNAL_SERVER_ERROR);
        }
    }

    @GetMapping("/avg-resident-memory")
    public ResponseEntity<?> getProxyMemoryUsage(
            @RequestParam(name = "hostName") String hostName,
            @RequestParam(name = "st") String startTimeStr,
            @RequestParam(name = "et") String endTimeStr) {
        try {
            if (startTimeStr != null && endTimeStr != null && !Common.validateStAndEt(startTimeStr, endTimeStr)) {
                return new ResponseEntity<>("Invalid start or end time", HttpStatus.BAD_REQUEST);
            }
            List<Map<String, Object>> result = proxyService.getProxyMemoryUsage(hostName, startTimeStr, endTimeStr);
            return new ResponseEntity<>(result, HttpStatus.OK);
        } catch (Exception e) {
            return new ResponseEntity<>("Error fetching proxy memory usage: " + e.getMessage(), HttpStatus.INTERNAL_SERVER_ERROR);
        }
    }

    @GetMapping("/request-latency")
    public ResponseEntity<?> getProxyRequestLatency(
            @RequestParam(name = "hostName") String hostName,
            @RequestParam(name = "st") String startTimeStr,
            @RequestParam(name = "et") String endTimeStr) {
        try {
            if (startTimeStr != null && endTimeStr != null && !Common.validateStAndEt(startTimeStr, endTimeStr)) {
                return new ResponseEntity<>("Invalid start or end time", HttpStatus.BAD_REQUEST);
            }
            List<Map<String, Object>> result = proxyService.getProxyRequestLatency(hostName, startTimeStr, endTimeStr);
            return new ResponseEntity<>(result, HttpStatus.OK);
        } catch (Exception e) {
            return new ResponseEntity<>("Error fetching proxy request latencies: " + e.getMessage(), HttpStatus.INTERNAL_SERVER_ERROR);
        }
    }

    @GetMapping("/process-metrics")
    public ResponseEntity<?> getProxyProcessMetrics(
            @RequestParam(name = "hostName") String hostName,
            @RequestParam(name = "st") String startTimeStr,
            @RequestParam(name = "et") String endTimeStr) {
        try {
            if (startTimeStr != null && endTimeStr != null && !Common.validateStAndEt(startTimeStr, endTimeStr)) {
                return new ResponseEntity<>("Invalid start or end time", HttpStatus.BAD_REQUEST);
            }
            List<Map<String, Object>> result = proxyService.getProxyProcessMetrics(hostName, startTimeStr, endTimeStr);
            return new ResponseEntity<>(result, HttpStatus.OK);
        } catch (Exception e) {
            return new ResponseEntity<>("Error fetching proxy process metrics: " + e.getMessage(), HttpStatus.INTERNAL_SERVER_ERROR);
        }
    }

    @GetMapping("/requests-rate")
    public ResponseEntity<?> getRequestsCounterRate(
            @RequestParam(name = "hostName") String hostName,
            @RequestParam(name = "st") String startTimeStr,
            @RequestParam(name = "et") String endTimeStr) {
        try {
            if (startTimeStr != null && endTimeStr != null && !Common.validateStAndEt(startTimeStr, endTimeStr)) {
                return new ResponseEntity<>("Invalid start or end time", HttpStatus.BAD_REQUEST);
            }
            List<Map<String, Object>> result = proxyService.getRequestsCounterRate(hostName, startTimeStr, endTimeStr);
            return new ResponseEntity<>(result, HttpStatus.OK);
        } catch (Exception e) {
            return new ResponseEntity<>("Error fetching proxy requests counter rate: " + e.getMessage(), HttpStatus.INTERNAL_SERVER_ERROR);
        }
    }

    @GetMapping("/client-error-rate")
    public ResponseEntity<?> getClientErrorResponsesRate(
            @RequestParam(name = "hostName") String hostName,
            @RequestParam(name = "st") String startTimeStr,
            @RequestParam(name = "et") String endTimeStr) {
        try {
            if (startTimeStr != null && endTimeStr != null && !Common.validateStAndEt(startTimeStr, endTimeStr)) {
                return new ResponseEntity<>("Invalid start or end time", HttpStatus.BAD_REQUEST);
            }
            List<Map<String, Object>> result = proxyService.getClientErrorResponsesRate(hostName, startTimeStr, endTimeStr);
            return new ResponseEntity<>(result, HttpStatus.OK);
        } catch (Exception e) {
            return new ResponseEntity<>("Error fetching proxy client error responses rate: " + e.getMessage(), HttpStatus.INTERNAL_SERVER_ERROR);
        }
    }
}
