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

import com.apmosys.aks.DTO.PaginatedLogsResponse;
import com.apmosys.aks.Service.LogsService;
import com.apmosys.aks.Utils.InputFormatter;

import lombok.RequiredArgsConstructor;

@RestController
@CrossOrigin(origins = "*")
@RequestMapping("/api/k8s/logs")
@RequiredArgsConstructor
public class LogsController {

    private final LogsService logsService;

    @GetMapping("/over-time")
    public ResponseEntity<?> getLogsOverTime(
            @RequestParam(value = "st") String st,
            @RequestParam(value = "et") String et) {

        if (!InputFormatter.validateStAndEt(st, et)) {
            return ResponseEntity.badRequest().body("Invalid start time or end time format.");
        }

        try {
            List<Map<String, Object>> result = logsService.getLogsOverTime(st, et);
            return ResponseEntity.ok(result);
        } catch (IOException e) {
            return ResponseEntity.internalServerError().body("Error fetching logs: " + e.getMessage());
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(e.getMessage());
        }
    }

    @GetMapping("/list")
    public ResponseEntity<?> getLogs(
            @RequestParam(value = "hostName") String hostName,
            @RequestParam(value = "st") String st,
            @RequestParam(value = "et") String et,
            @RequestParam(value = "size", defaultValue = "50") int size,
            @RequestParam(value = "page", defaultValue = "1") int page,
            @RequestParam Map<String, String> allParams) {

        if (!InputFormatter.validateStAndEt(st, et)) {
            return ResponseEntity.badRequest().body("Invalid start time or end time format.");
        }

        try {
            Map<String, String> searchParams = allParams.entrySet().stream()
                .filter(entry -> !entry.getKey().equals("hostName") &&
                                 !entry.getKey().equals("st") &&
                                 !entry.getKey().equals("et") &&
                                 !entry.getKey().equals("size") &&
                                 !entry.getKey().equals("page"))
                .collect(java.util.stream.Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));

            PaginatedLogsResponse result = logsService.getLogsByPage(hostName, st, et, page, size, searchParams);
            return ResponseEntity.ok(result);
        } catch (IOException e) {
            return ResponseEntity.internalServerError().body("Error fetching logs: " + e.getMessage());
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(e.getMessage());
        }
    }
    @GetMapping("/levels-over-time")
    public ResponseEntity<?> getLogsByLevelOverTime(
            @RequestParam(value = "hostName") String hostName,
            @RequestParam(value = "st") String st,
            @RequestParam(value = "et") String et) {

        if (!InputFormatter.validateStAndEt(st, et)) {
            return ResponseEntity.badRequest().body("Invalid start time or end time format.");
        }

        try {
            List<Map<String, Object>> result = logsService.getLogsByLevelOverTime(hostName, st, et);
            return ResponseEntity.ok(result);
        } catch (IOException e) {
            return ResponseEntity.internalServerError().body("Error fetching logs by level: " + e.getMessage());
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(e.getMessage());
        }
    }
}
