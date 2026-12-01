package com.apmosys.aks.DTO;

import java.time.Instant;

import lombok.AllArgsConstructor;
import lombok.Data;

@Data
@AllArgsConstructor
public class ApiServerRateDto {
    private Instant timestamp;
    private String resource;
    private double ratePerSecond;
}
