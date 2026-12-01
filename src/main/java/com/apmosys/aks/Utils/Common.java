package com.apmosys.aks.Utils;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public class Common {

    public static final String TIME_ZONE = "Asia/Kolkata";

    public static DateTimeFormatter dateTimeFormatter = DateTimeFormatter.ofPattern("yyyyMMddHHmm")
            .withZone(ZoneId.of(TIME_ZONE));

    public static String formatTime(String time, String interval) {
        switch (interval) {
            case "1d":
                return time.substring(0, 8); // yyyyMMdd
            case "1h":
                return time.substring(0, 10); // yyyyMMddHH
            default:
                return time; // yyyyMMddHHmm
        }
    }

    public static Set<String> calculateExpectedBuckets(Instant startTime, Instant endTime, String interval) {
        Set<String> expectedBuckets = new HashSet<>();
        ZonedDateTime currentTime = ZonedDateTime.ofInstant(startTime, ZoneId.of(TIME_ZONE));
        long intervalMinutes = parseIntervalToMinutes(interval);

        ZonedDateTime currentIntervalStart = alignToIntervalStart(currentTime, intervalMinutes);

        expectedBuckets.add(formatTime(dateTimeFormatter.format(currentIntervalStart), interval));

        while (true) {
            switch (interval) {
                case "1d":
                    currentIntervalStart = currentIntervalStart.plusDays(1);
                    break;
                case "1h":
                    currentIntervalStart = currentIntervalStart.plusHours(1);
                    break;
                default:
                    currentIntervalStart = currentIntervalStart.plusMinutes(1);
            }
            if (currentIntervalStart.toInstant().isBefore(endTime)) {
                expectedBuckets.add(formatTime(dateTimeFormatter.format(currentIntervalStart), interval));
            } else {
                break;
            }
        }

        return expectedBuckets;
    }

    public static ZonedDateTime alignToIntervalStart(ZonedDateTime time, long intervalMinutes) {
        if (intervalMinutes >= 60) {
            time = time.withMinute(0);
        }
        if (intervalMinutes >= 24 * 60) {
            time = time.withHour(0);
        }
        return time;
    }

    public static long parseIntervalToMinutes(String interval) {
        switch (interval) {
            case "1d":
                return 24 * 60;
            case "1h":
                return 60;
            case "1m":
                return 1;
            default:
                throw new IllegalArgumentException("Unknown interval: " + interval);
        }
    }

    public static String getInterval(Duration duration) {
        String interval;
        if (duration.toMinutes() > 1440) {
            interval = "1d";
        } else if (duration.toMinutes() > 60) {
            interval = "1h";
        } else {
            interval = "1m";
        }
        return interval;
    }

    public static byte[] decode(String encodedData) {
        return Base64.getDecoder().decode(encodedData);
    }

    public static String decodeBase64(String encoded) {
        try {
            byte[] decodedBytes = Base64.getDecoder().decode(encoded);
            return new String(decodedBytes, StandardCharsets.UTF_8);
        } catch (Exception e) {
            return encoded;
        }

    }

    public static Instant parseInstant(String time) {
        try {
            return Instant.from(dateTimeFormatter.parse(time));
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("Invalid date format. Expected format: 'yyyyMMddHHmm'");
        }
    }

    public static List<Map<String, Object>> fillMissingBuckets(List<Map<String, Object>> result, Instant st, Instant et,
            String interval) {
        Set<String> expectedBuckets = Common.calculateExpectedBuckets(st, et, interval);
        Set<String> existingTimeBuckets = result.stream()
                .map(hit -> (String) hit.get("time_bucket"))
                .collect(Collectors.toSet());

        for (String expectedBucket : expectedBuckets) {
            if (!existingTimeBuckets.contains(expectedBucket)) {
                Map<String, Object> missingEntry = new HashMap<>();
                missingEntry.put("time_bucket", expectedBucket);
                result.add(missingEntry);
            }
        }
        result.sort(Comparator.comparing(hit -> (String) hit.get("time_bucket")));
        return result;
    }

    public static List<String> encodeServices(List<String> serviceIds) {
        List<String> encodedServiceIds = new ArrayList<>();
        for (String id : serviceIds) {
            id = Base64.getEncoder().encodeToString(id.getBytes()) + ".1";
            encodedServiceIds.add(id);
        }
        return encodedServiceIds;
    }

    public static boolean validateStAndEt(String st, String et) {
        return st != null && et != null && (st.matches("\\d{12}") && et.matches("\\d{12}") ||
                st.matches("\\d{14}") && et.matches("\\d{14}"));
    }

    public static long convertToEpoch(String time) {

        return LocalDateTime.parse(time, dateTimeFormatter)
                .atZone(ZoneId.of(TIME_ZONE))
                .toInstant()
                .toEpochMilli();
    }

}
