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

import com.apmosys.aks.Service.ClusterOverviewService;
import com.apmosys.aks.Utils.Common;

import lombok.RequiredArgsConstructor;

@RestController
@CrossOrigin(origins = "*")
@RequestMapping("/api/k8s/cluster/overview")
@RequiredArgsConstructor
public class ClusterOverviewController {

    private final ClusterOverviewService clusterOverviewService;

    @GetMapping("/memory")
    public ResponseEntity<List<Map<String, Object>>> getMemoryUsageOverTime(
            @RequestParam("hostName") String hostName,
            @RequestParam(value = "namespace", required = false) String namespace,
            @RequestParam("st") String startTimeStr,
            @RequestParam("et") String endTimeStr) {
        try {
            if (!Common.validateStAndEt(startTimeStr, endTimeStr)) {
                return ResponseEntity.badRequest().build();
            }

            List<Map<String, Object>> data = clusterOverviewService.getMemoryUsageOverTime(namespace, hostName,
                    startTimeStr, endTimeStr);
            return ResponseEntity.ok(data);
        } catch (IOException e) {
            System.out.println(e);
            return ResponseEntity.internalServerError().build();
        }
    }

    @GetMapping("/cores")
    public ResponseEntity<List<Map<String, Object>>> getCoresUsageOverTime(
            @RequestParam("hostName") String hostName,
            @RequestParam(value = "namespace", required = false) String namespace,
            @RequestParam("st") String startTimeStr,
            @RequestParam("et") String endTimeStr) {
        try {
            if (!Common.validateStAndEt(startTimeStr, endTimeStr)) {
                return ResponseEntity.badRequest().build();
            }

            List<Map<String, Object>> data = clusterOverviewService.getCoresUsageOverTime(namespace, hostName,
                    startTimeStr, endTimeStr);
            return ResponseEntity.ok(data);
        } catch (IOException e) {
            System.out.println(e);
            return ResponseEntity.internalServerError().build();
        }
    }

    @GetMapping("/pods/namespace")
    public ResponseEntity<List<Map<String, Object>>> getRunningPodsPerNamespace(
            @RequestParam("hostName") String hostName,
            @RequestParam("st") String startTimeStr,
            @RequestParam("et") String endTimeStr,
            @RequestParam(value = "namespace", required = false) String namespace) {
        try {
            if (!Common.validateStAndEt(startTimeStr, endTimeStr)) {
                return ResponseEntity.badRequest().build();
            }

            List<Map<String, Object>> data = clusterOverviewService.getRunningPodsPerNamespace(hostName, startTimeStr,
                    endTimeStr, namespace);
            return ResponseEntity.ok(data);
        } catch (IOException e) {
            System.out.println(e);
            return ResponseEntity.internalServerError().build();
        }
    }

    @GetMapping("/pods/status")
    public ResponseEntity<Map<String, Long>> getPodStatusCounts(
            @RequestParam("hostName") String hostName,
            @RequestParam(value = "namespace", required = false) String namespace,
            @RequestParam("st") String startTimeStr,
            @RequestParam("et") String endTimeStr) {
        try {
            if (!Common.validateStAndEt(startTimeStr, endTimeStr)) {
                return ResponseEntity.badRequest().build();
            }

            Map<String, Long> data = clusterOverviewService.getPodStatusCounts(hostName, startTimeStr, endTimeStr,
                    namespace);
            return ResponseEntity.ok(data);
        } catch (IOException e) {
            System.out.println(e);
            return ResponseEntity.internalServerError().build();
        }
    }

    @GetMapping("/deployments/status")
    public ResponseEntity<Map<String, Double>> getDeploymentStatusCounts(
            @RequestParam("hostName") String hostName,
            @RequestParam(value = "namespace", required = false) String namespace,
            @RequestParam("st") String startTimeStr,
            @RequestParam("et") String endTimeStr) {
        try {
            if (!Common.validateStAndEt(startTimeStr, endTimeStr)) {
                return ResponseEntity.badRequest().build();
            }

            Map<String, Double> data = clusterOverviewService.getDeploymentStatusCounts(hostName, startTimeStr,
                    endTimeStr, namespace);
            return ResponseEntity.ok(data);
        } catch (IOException e) {
            System.out.println(e);
            return ResponseEntity.internalServerError().build();
        }
    }

    @GetMapping("/daemonsets/status")
    public ResponseEntity<Map<String, Double>> getDaemonSetStatusCounts(
            @RequestParam("hostName") String hostName,
            @RequestParam(value = "namespace", required = false) String namespace,
            @RequestParam("st") String startTimeStr,
            @RequestParam("et") String endTimeStr) {
        try {
            if (!Common.validateStAndEt(startTimeStr, endTimeStr)) {
                return ResponseEntity.badRequest().build();
            }

            Map<String, Double> data = clusterOverviewService.getDaemonSetStatusCounts(hostName, startTimeStr,
                    endTimeStr, namespace);
            return ResponseEntity.ok(data);
        } catch (IOException e) {
            System.out.println(e);
            return ResponseEntity.internalServerError().build();
        }
    }

    @GetMapping("/replicasets/status")
    public ResponseEntity<Map<String, Double>> getReplicaSetStatusCounts(
            @RequestParam("hostName") String hostName,
            @RequestParam(value = "namespace", required = false) String namespace,
            @RequestParam("st") String startTimeStr,
            @RequestParam("et") String endTimeStr) {
        try {
            if (!Common.validateStAndEt(startTimeStr, endTimeStr)) {
                return ResponseEntity.badRequest().build();
            }

            Map<String, Double> data = clusterOverviewService.getReplicaSetStatusCounts(hostName, startTimeStr,
                    endTimeStr, namespace);
            return ResponseEntity.ok(data);
        } catch (IOException e) {
            System.out.println(e);
            return ResponseEntity.internalServerError().build();
        }
    }

    @GetMapping("/pods/top-cpu")
    public ResponseEntity<Map<String, Double>> getTopCpuIntensivePods(
            @RequestParam("hostName") String hostName,
            @RequestParam(value = "namespace", required = false) String namespace,
            @RequestParam("st") String startTimeStr,
            @RequestParam("et") String endTimeStr) {
        try {
            if (!Common.validateStAndEt(startTimeStr, endTimeStr)) {
                return ResponseEntity.badRequest().build();
            }

            Map<String, Double> data = clusterOverviewService.getTopCpuIntensivePods(hostName, startTimeStr, endTimeStr,
                    namespace);
            return ResponseEntity.ok(data);
        } catch (IOException e) {
            System.out.println(e);
            return ResponseEntity.internalServerError().build();
        }
    }

    @GetMapping("/pods/top-memory")
    public ResponseEntity<Map<String, Double>> getTopMemoryIntensivePods(
            @RequestParam("hostName") String hostName,
            @RequestParam(value = "namespace", required = false) String namespace,
            @RequestParam("st") String startTimeStr,
            @RequestParam("et") String endTimeStr) {
        try {
            if (!Common.validateStAndEt(startTimeStr, endTimeStr)) {
                return ResponseEntity.badRequest().build();
            }

            Map<String, Double> data = clusterOverviewService.getTopMemoryIntensivePods(hostName, startTimeStr,
                    endTimeStr, namespace);
            return ResponseEntity.ok(data);
        } catch (IOException e) {
            System.out.println(e);
            return ResponseEntity.internalServerError().build();
        }
    }

    @GetMapping("/pods/top-cpu-limit")
    public ResponseEntity<Map<String, Double>> getTopCpuIntensivePodsPerLimit(
            @RequestParam("hostName") String hostName,
            @RequestParam(value = "namespace", required = false) String namespace,
            @RequestParam("st") String startTimeStr,
            @RequestParam("et") String endTimeStr) {
        try {
            if (!Common.validateStAndEt(startTimeStr, endTimeStr)) {
                return ResponseEntity.badRequest().build();
            }

            Map<String, Double> data = clusterOverviewService.getTopCpuIntensivePodsPerLimit(hostName, startTimeStr,
                    endTimeStr, namespace);
            return ResponseEntity.ok(data);
        } catch (IOException e) {
            System.out.println(e);
            return ResponseEntity.internalServerError().build();
        }
    }

    @GetMapping("/pods/top-memory-limit")
    public ResponseEntity<Map<String, Double>> getTopMemoryIntensivePodsPerLimit(
            @RequestParam("hostName") String hostName,
            @RequestParam(value = "namespace", required = false) String namespace,
            @RequestParam("st") String startTimeStr,
            @RequestParam("et") String endTimeStr) {
        try {
            if (!Common.validateStAndEt(startTimeStr, endTimeStr)) {
                return ResponseEntity.badRequest().build();
            }

            Map<String, Double> data = clusterOverviewService.getTopMemoryIntensivePodsPerLimit(hostName, startTimeStr,
                    endTimeStr, namespace);
            return ResponseEntity.ok(data);
        } catch (IOException e) {
            System.out.println(e);
            return ResponseEntity.internalServerError().build();
        }
    }

    @GetMapping("/nodes/status")
    public ResponseEntity<Map<String, Long>> getNodeStatusCounts(
            @RequestParam("hostName") String hostName,
            @RequestParam("st") String startTimeStr,
            @RequestParam("et") String endTimeStr) {
        try {
            if (!Common.validateStAndEt(startTimeStr, endTimeStr)) {
                return ResponseEntity.badRequest().build();
            }

            Map<String, Long> data = clusterOverviewService.getNodeStatusCounts(hostName, startTimeStr, endTimeStr);
            return ResponseEntity.ok(data);
        } catch (IOException e) {
            System.out.println(e);
            return ResponseEntity.internalServerError().build();
        }
    }

    @GetMapping("/node-overview")
    public ResponseEntity<Map<String, Object>> getClusterNodeOverview(
            @RequestParam("hostName") String hostName,
            @RequestParam("st") String startTimeStr,
            @RequestParam("et") String endTimeStr) {
        try {
            if (!Common.validateStAndEt(startTimeStr, endTimeStr)) {
                return ResponseEntity.badRequest().build();
            }

            Map<String, Object> data = clusterOverviewService.getClusterNodeOverview(hostName, startTimeStr,
                    endTimeStr);
            return ResponseEntity.ok(data);
        } catch (IOException e) {
            System.out.println(e);
            return ResponseEntity.internalServerError().build();
        }
    }

    @GetMapping("/namespaces/unique")
    public ResponseEntity<List<Map<String, Object>>> getUniqueNamespaces(
            @RequestParam("hostName") String hostName,
            @RequestParam("st") String startTimeStr,
            @RequestParam("et") String endTimeStr) {
        try {
            if (!Common.validateStAndEt(startTimeStr, endTimeStr)) {
                return ResponseEntity.badRequest().build();
            }

            List<Map<String, Object>> data = clusterOverviewService.getUniqueNamespaces(hostName, startTimeStr,
                    endTimeStr);
            return ResponseEntity.ok(data);
        } catch (IOException e) {
            System.out.println(e);
            return ResponseEntity.internalServerError().build();
        }
    }
}
