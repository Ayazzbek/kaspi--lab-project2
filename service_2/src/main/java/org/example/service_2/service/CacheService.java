package org.example.service_2.service;

import lombok.extern.slf4j.Slf4j;
import org.example.service_2.dto.AppealInfoResponse;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;

@Slf4j
@Service
public class CacheService {

    @Autowired
    private RedisTemplate<String, Object> redisTemplate;

    private static final String CACHE_KEY_PREFIX = "appeal:";
    private static final Duration DEFAULT_TTL = Duration.ofHours(24);

    public AppealInfoResponse getAppealInfo(String appealId) {
        String key = CACHE_KEY_PREFIX + appealId;

        try {
            AppealInfoResponse response = (AppealInfoResponse) redisTemplate.opsForValue().get(key);

            if (response != null) {
                log.debug("Cache hit for appeal ID: {}", appealId);
                return response;
            } else {
                log.debug("Cache miss for appeal ID: {}", appealId);
                return null;
            }
        } catch (Exception e) {
            log.error("Error reading from cache for appeal {}: {}", appealId, e.getMessage());
            return null;
        }
    }

    public void updateAppealInfo(String appealId, AppealInfoResponse appealInfo) {
        String key = CACHE_KEY_PREFIX + appealId;

        try {
            redisTemplate.opsForValue().set(key, appealInfo, DEFAULT_TTL);
            log.info("Updated cache for appeal ID: {}", appealId);
        } catch (Exception e) {
            log.error("Error updating cache for appeal {}: {}", appealId, e.getMessage());
        }
    }

    public void deleteAppealInfo(String appealId) {
        String key = CACHE_KEY_PREFIX + appealId;

        try {
            redisTemplate.delete(key);
            log.info("Deleted cache for appeal ID: {}", appealId);
        } catch (Exception e) {
            log.error("Error deleting cache for appeal {}: {}", appealId, e.getMessage());
        }
    }
}