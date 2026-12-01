package com.apmosys.aks.Service;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.apmosys.aks.Entity.ApplicationMaster;
import com.apmosys.aks.Entity.NodeMetadata;
import com.apmosys.aks.Repository.ApplicationRepository;
import com.apmosys.aks.Repository.NodeMetadataRepository;
import java.util.ArrayList;

import lombok.RequiredArgsConstructor;

@Service
@RequiredArgsConstructor
public class ClusterMetadataService {

    @Autowired
    private final ApplicationRepository applicationRepository;

    @Autowired
    private final NodeMetadataRepository nodeMetadataRepository;

    public Map<String, List<Map<String, Object>>> getClusterStructure() {
        List<ApplicationMaster> applications = applicationRepository.findByApplicationType("KUBERNETES");
        Map<String, List<Map<String, Object>>> result = new HashMap<>();

        for (ApplicationMaster app : applications) {
            if (app.getNodes() != null) {
                List<Map<String, Object>> nodeDetails = app.getNodes().stream().map(node -> {
                    Map<String, Object> map = new HashMap<>();
                    map.put("nodeName", node.getNodeName());
                    map.put("hostName", node.getHostName());
                    // map.put("id", node.getId());
                    return map;
                }).collect(Collectors.toList());
                result.put(app.getApplicationName(), nodeDetails);
            }
        }

        return result;
    }

    public Map<String, List<Map<String, Object>>> getNodesByClusterAndAppId(List<String> clusterAppIdList) {
        Map<String, List<Map<String, Object>>> result = new HashMap<>();

        if (clusterAppIdList == null || clusterAppIdList.isEmpty()) {
            return result;
        }

        for (String item : clusterAppIdList) {
            String[] parts = item.split(",");
            if (parts.length == 2) {
                String clusterName = parts[0];
                try {
                    int appId = Integer.parseInt(parts[1]);
                    List<NodeMetadata> nodes = nodeMetadataRepository.findByApplicationAppID(appId);
                    
                    List<Map<String, Object>> nodeDetails = new ArrayList<>();
                    if (nodes != null) {
                        nodeDetails = nodes.stream().map(node -> {
                            Map<String, Object> map = new HashMap<>();
                            map.put("nodeName", node.getNodeName());
                            map.put("hostName", node.getHostName());
                            return map;
                        }).collect(Collectors.toList());
                    }
                    result.put(clusterName, nodeDetails);
                } catch (NumberFormatException e) {
                    // Ignore invalid numbers
                }
            }
        }

        return result;
    }
}
