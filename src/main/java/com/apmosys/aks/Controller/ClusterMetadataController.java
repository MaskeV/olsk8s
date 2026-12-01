package com.apmosys.aks.Controller;

import java.util.List;
import java.util.Map;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.apmosys.aks.Service.ClusterMetadataService;

import lombok.RequiredArgsConstructor;

@RestController
@CrossOrigin(origins = "*")
@RequestMapping("/api/k8s/metadata")
@RequiredArgsConstructor
public class ClusterMetadataController {

    @Autowired
    private final ClusterMetadataService clusterMetadataService;

    @GetMapping("/structure")
    public ResponseEntity<Map<String, List<Map<String, Object>>>> getClusterStructure() {
        try {
            return ResponseEntity.ok(clusterMetadataService.getClusterStructure());
        } catch (Exception e) {
            return ResponseEntity.internalServerError().build();
        }
    }

    @PostMapping("/nodes-by-appid")
    public ResponseEntity<Map<String, List<Map<String, Object>>>> getNodesByAppId(@RequestBody List<String> clusterAppIdList) {
        try {
            return ResponseEntity.ok(clusterMetadataService.getNodesByClusterAndAppId(clusterAppIdList));
        } catch (Exception e) {
            return ResponseEntity.internalServerError().build();
        }
    }
}
