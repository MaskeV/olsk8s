package com.apmosys.aks.DTO;

public class ApiServerMetricPercent {

    private String subresource;
    private long count;
    private double percentage;

    public ApiServerMetricPercent(String subresource, long count, double percentage) {
        this.subresource = subresource;
        this.count = count;
        this.percentage = percentage;
    }

    public String getSubresource() {
        return subresource;
    }

    public long getCount() {
        return count;
    }

    public double getPercentage() {
        return percentage;
    }
}
