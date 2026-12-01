package com.apmosys.aks.DTO;

import java.util.List;
import java.util.Map;

public class PaginatedLogsResponse {
    private List<Map<String, Object>> logs;
    private Object[] nextPageToken;
    private long totalHits;
    private boolean hasMore;

    public PaginatedLogsResponse(List<Map<String, Object>> logs, Object[] nextPageToken, 
                                 long totalHits, boolean hasMore) {
        this.logs = logs;
        this.nextPageToken = nextPageToken;
        this.totalHits = totalHits;
        this.hasMore = hasMore;
    }

    public List<Map<String, Object>> getLogs() { return logs; }
    public Object[] getNextPageToken() { return nextPageToken; }
    public long getTotalHits() { return totalHits; }
    public boolean hasMore() { return hasMore; }
}
