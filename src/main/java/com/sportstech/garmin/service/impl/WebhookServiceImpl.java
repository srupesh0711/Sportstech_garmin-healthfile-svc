package com.sportstech.garmin.service.impl;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.BeanUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import com.sportstech.config.model.Event;
import com.sportstech.config.util.AuthUtil;
import com.sportstech.config.util.KafkaUtil;
import com.sportstech.garmin.repository.GarminActivityLogRepository;
import com.sportstech.garmin.repository.GarminAggregatedDataRepository;
import com.sportstech.garmin.repository.GarminDailyMetricsRepository;
import com.sportstech.garmin.repository.GarminDeletedUserActivityLogRepository;
import com.sportstech.garmin.repository.GarminEpochsMetricsRepository;
import com.sportstech.garmin.repository.GarminRepository;
import com.sportstech.garmin.repository.GarminSleepDataRepository;
import com.sportstech.garmin.service.WebhookService;
import com.sportstech.model.healthfile.HealthFileData;
import com.sportstech.model.healthfile.dto.SleepDataDTO;
import com.sportstech.model.healthfile.garmin.Garmin;
import com.sportstech.model.healthfile.garmin.GarminActivities;
import com.sportstech.model.healthfile.garmin.GarminActivityLog;
import com.sportstech.model.healthfile.garmin.GarminAggregatedData;
import com.sportstech.model.healthfile.garmin.GarminDailiesRootObject;
import com.sportstech.model.healthfile.garmin.GarminDailyMetrics;
import com.sportstech.model.healthfile.garmin.GarminDeletedUserActivityLog;
import com.sportstech.model.healthfile.garmin.GarminEpochsMetrics;
import com.sportstech.model.healthfile.garmin.GarminEpochsRootObject;
import com.sportstech.model.healthfile.garmin.GarminSleepData;
import com.sportstech.model.healthfile.garmin.GarminSleepRootObject;
import com.sportstech.model.healthfile.kafka.SummarisedEventData;
import com.sportstech.model.user.User;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Service
public class WebhookServiceImpl implements WebhookService {

	@Autowired
	private GarminActivityLogRepository garminActivityLogRepository;

	@Autowired
	private GarminDeletedUserActivityLogRepository garminDeletedUserActivityLogRepository;

	@Autowired
	private GarminRepository garminRepository;

	@Autowired
	private GarminDailyMetricsRepository garminDailiesRepository;

	@Autowired
	private GarminSleepDataRepository garminSleepDataRepository;

	@Autowired
	private GarminEpochsMetricsRepository garminEpochsMetricsRepository;

	@Autowired
	private GarminAggregatedDataRepository garminAggregatedDataRepository;

	@Autowired
	private RedissonClient redissonClient;

	@Autowired
	private KafkaUtil kafkaUtil;

	@Value("${kafka.topic.health.file.data.processor}")
	private String healthFileDataUpdateTopic;

	@Value("${kafka.topic.health.file.summarised.data.processor}")
	private String healthFileSummarisedDataUpdateKafkaTopic;

	private final ExecutorService executorService = Executors.newFixedThreadPool(10);

	@Override
	public String getGarminActivities(GarminActivities activities) {
		executorService.submit(() -> processWebhookData(AuthUtil.getAuthToken(), activities));
		return "ok";
	}

	private void processWebhookData(String token, GarminActivities activities) {
		List<GarminActivityLog> activityLogs = activities.getActivities();
		List<GarminActivityLog> validActivityLogs = new ArrayList<>();
		List<GarminDeletedUserActivityLog> deletedActivityLogs = new ArrayList<>();
		activityLogs = activityLogs.stream().map(activity -> {
			Optional<Garmin> device = garminRepository.findByGarminUserIdAndStatus(activity.getUserId(), "ACTIVE");
			if (device.isPresent()) {
				activity.setUser(device.get().getUser());
				validActivityLogs.add(activity);
			} else {
				GarminDeletedUserActivityLog deletedLog = new GarminDeletedUserActivityLog();
				BeanUtils.copyProperties(activity, deletedLog);
				deletedActivityLogs.add(deletedLog);
			}
			return activity;
		}).collect(Collectors.toList());

		if (!validActivityLogs.isEmpty()) {
			activityLogs = garminActivityLogRepository.saveAll(validActivityLogs);
		}

		if (!deletedActivityLogs.isEmpty()) {
			garminDeletedUserActivityLogRepository.saveAll(deletedActivityLogs);
		}

		activityLogs.forEach(eachActivity -> {

			// Calculate the nearest 5 minutes data entry
			String formattedDate = getFormattedDate(
					eachActivity.getStartTimeInSeconds() + eachActivity.getDurationInSeconds(),
					eachActivity.getStartTimeOffsetInSeconds());
			LocalDateTime localDateTime = resolveDateTime(formattedDate);
			LocalDateTime fromMinute = localDateTime.truncatedTo(ChronoUnit.MINUTES)
					.minusMinutes(localDateTime.getMinute() % 5);

			GarminAggregatedData aggregatedData = findAggregated(eachActivity.getUser().getId(), fromMinute);
			aggregatedData.setWorkoutDurationInSeconds(
					aggregatedData.getWorkoutDurationInSeconds() + eachActivity.getDurationInSeconds());
			aggregatedData.setAvgBpm(eachActivity.getAverageHeartRateInBeatsPerMinute());
			saveAggregatedData(aggregatedData, token);
		});

		sendFormattedData(activityLogs);
	}

	private void sendFormattedData(List<GarminActivityLog> activitiesToSave) {
		activitiesToSave.stream().forEach(activity -> {
			HealthFileData data = new HealthFileData();
			data.setSource("GARMIN");
			data.setSourceType("WEARABLES");
			data.setUser(User.builder().id(activity.getUser().getId()).build());
			data.setStartTime(Instant.ofEpochSecond(activity.getStartTimeInSeconds()));
			data.setEndTime(null);
			data.setActivityId(activity.getActivityId());
			data.setActivityName(activity.getActivityType());
			data.setAvgBpm(activity.getAverageHeartRateInBeatsPerMinute());
			data.setCalories(activity.getActiveKilocalories());
			data.setDistance(activity.getDistanceInMeters());
			data.setDuration(activity.getDurationInSeconds());
			data.setSteps(activity.getSteps());
			data.setSpeed(activity.getAverageSpeedInMetersPerSecond());
			data.setPace(activity.getAveragePaceInMinutesPerKilometer());
			data.setClient(null);
			data.setCategoryName(activity.getActivityType());
			Event<HealthFileData> event = Event.<HealthFileData>builder().name("garmin-formatted-activity-log").data(data)
					.build();
			// TODO : NullPointerException: Cannot invoke
			// "com.sportstech.config.dto.UserPrincipal.getContextId()" because the return
			// value of "com.sportstech.config.util.AuthUtil.getUserPrincipal()" is null
			kafkaUtil.sendMessage(healthFileDataUpdateTopic, event);
		});
	}

	@Override
	public String getUserDailies(GarminDailiesRootObject garminDailies) {
		garminDailies.getDailies().stream().forEach(daily -> {
			Optional<Garmin> garmin = garminRepository.findByGarminUserId(daily.getUserId());
			if (garmin.isPresent()) {
				boolean garminDailyMetricsExists = garminDailiesRepository
						.checkIfGarmingDailyMetricsExistsByUserIdAndDataReceivedTime(
								daily.getStartTimeInSeconds() + daily.getDurationInSeconds(), garmin.get().getUser().getId());
				GarminDailyMetrics updatedOrNewDailyMetrics = null;
				if (garminDailyMetricsExists) {
					GarminDailyMetrics dailyMetrics = garminDailiesRepository.getByUserIdAndDataReceivedTime(
							daily.getStartTimeInSeconds() + daily.getDurationInSeconds(), garmin.get().getUser().getId()).get();
					dailyMetrics.setUser(garmin.get().getUser());
					dailyMetrics.setUserId(garmin.get().getGarminUserId());
					dailyMetrics.setUserAccessToken(garmin.get().getAccessToken());
					dailyMetrics.setCalendarDate(daily.getCalendarDate());
					dailyMetrics.setActiveKilocalories(daily.getActiveKilocalories());
					dailyMetrics.setBmrKilocalories(daily.getBmrKilocalories());
					dailyMetrics.setSteps(daily.getSteps());
					dailyMetrics.setDistanceInMeters(daily.getDistanceInMeters());
					dailyMetrics.setDurationInSeconds(daily.getDurationInSeconds());
					dailyMetrics.setActiveTimeInSeconds(daily.getActiveTimeInSeconds());
					dailyMetrics.setStartTimeInSeconds(daily.getStartTimeInSeconds());
					dailyMetrics.setStartTimeOffsetInSeconds(daily.getStartTimeOffsetInSeconds());
					dailyMetrics.setModerateIntensityDurationInSeconds(daily.getModerateIntensityDurationInSeconds());
					dailyMetrics.setVigorousIntensityDurationInSeconds(daily.getVigorousIntensityDurationInSeconds());
					dailyMetrics.setFloorsClimbed(daily.getFloorsClimbed());
					dailyMetrics.setMinHeartRateInBeatsPerMinute(daily.getMinHeartRateInBeatsPerMinute());
					dailyMetrics.setMaxHeartRateInBeatsPerMinute(daily.getMaxHeartRateInBeatsPerMinute());
					dailyMetrics.setAverageHeartRateInBeatsPerMinute(daily.getAverageHeartRateInBeatsPerMinute());
					dailyMetrics.setRestingHeartRateInBeatsPerMinute(daily.getRestingHeartRateInBeatsPerMinute());
					dailyMetrics.setTimeOffsetHeartRateSamples(
							Objects.nonNull(daily.getTimeOffsetHeartRateSamples()) ? daily.getTimeOffsetHeartRateSamples() : null);
					dailyMetrics.setIncomingDataCount(dailyMetrics.getIncomingDataCount() + 1);
					dailyMetrics.setDataReceivedTime(daily.getStartTimeInSeconds() + daily.getDurationInSeconds());
					updatedOrNewDailyMetrics = garminDailiesRepository.save(dailyMetrics);
				} else {
					daily.setUser(User.builder().id(garmin.get().getUser().getId()).build());
					daily.setIncomingDataCount(1);
					daily.setDataReceivedTime(daily.getStartTimeInSeconds() + daily.getDurationInSeconds());
					updatedOrNewDailyMetrics = garminDailiesRepository.save(daily);
				}

				List<GarminSleepData> sleepData = garminSleepDataRepository
						.getGarminSleepDataByDailyMetricsId(updatedOrNewDailyMetrics.getId());
				List<SleepDataDTO> sleepDataDtoList = new ArrayList<>();
				sleepData.stream().forEach(sd -> {
					long endTime = sd.getStartTimeInSeconds() + sd.getDurationInSeconds();
					sleepDataDtoList.add(SleepDataDTO.builder().date(sd.getCalendarDate()).duration(sd.getDurationInSeconds())
							.startTime(getFormattedDate(sd.getStartTimeInSeconds(), sd.getStartTimeOffsetInSeconds()))
							.endTime(getFormattedDate(endTime, sd.getStartTimeOffsetInSeconds())).build());
				});

				String formattedDate = getFormattedDate(updatedOrNewDailyMetrics.getDataReceivedTime(),
						updatedOrNewDailyMetrics.getStartTimeOffsetInSeconds());
				LocalDateTime localDateTime = resolveDateTime(formattedDate);
				LocalDateTime fromMinute = localDateTime.truncatedTo(ChronoUnit.MINUTES)
						.minusMinutes(localDateTime.getMinute() % 5);

				GarminAggregatedData aggregatedData = findAggregated(garmin.get().getUser().getId(), fromMinute);
				aggregatedData.setAvgBpm(updatedOrNewDailyMetrics.getAverageHeartRateInBeatsPerMinute());
				aggregatedData.setRestingHearRate(updatedOrNewDailyMetrics.getRestingHeartRateInBeatsPerMinute());
				aggregatedData
						.setStartTimeInSeconds(aggregatedData.getStartTimeInSeconds() != 0 ? aggregatedData.getStartTimeInSeconds()
								: updatedOrNewDailyMetrics.getDataReceivedTime());
				aggregatedData.setStartTimeOffsetInSeconds(
						aggregatedData.getStartTimeOffsetInSeconds() != 0 ? aggregatedData.getStartTimeOffsetInSeconds()
								: updatedOrNewDailyMetrics.getStartTimeOffsetInSeconds());
				saveAggregatedData(aggregatedData, AuthUtil.getAuthToken());

			} else {
				log.info("Garmin user details not present");
			}

		});
		return "saved garmin dailies entry";

	}

	@Override
	public String getGarminSleepData(GarminSleepRootObject garminSleepData) {
		garminSleepData.getSleep().stream().forEach(s -> {
			Optional<Garmin> garmin = garminRepository.findByGarminUserId(s.getUserId());
			if (garmin.isPresent()) {
				Optional<GarminDailyMetrics> dailyMetricsOptional = garminDailiesRepository
						.getGarminDailyMetricsByUserIdAndDate(s.getCalendarDate(), s.getUserId());
				if (dailyMetricsOptional.isPresent()) {
					GarminDailyMetrics garminDailyMetrics = dailyMetricsOptional.get();
					s.setUser(User.builder().id(garmin.get().getUser().getId()).build());
					s.setGarminDailyMetricId(garminDailyMetrics.getId());
					garminSleepDataRepository.save(s);
				}

				// else {
				// // TODO: remove while finalizing the code since this is just for local
				// s.setUser(User.builder().id(1l).build());
				// s.setGarminDailyMetricId(1l);
				// garminSleepDataRepository.save(s);
				// }

			}
		});
		return "saved garmin sleep data";
	}

	private String getFormattedDate(long timeInSeconds, long timeOffsetInSeconds) {
		Instant instant = Instant.ofEpochSecond(timeInSeconds);
		ZoneOffset zoneOffset = ZoneOffset.ofTotalSeconds((int) timeOffsetInSeconds);
		ZonedDateTime zonedDateTime = instant.atOffset(zoneOffset).toZonedDateTime();

		DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
		String formattedDate = zonedDateTime.format(formatter);
		log.info("FORMATTED DATE: {}", formattedDate);
		return formattedDate;
	}

	@Override
	public String getGarminEpochs(GarminEpochsRootObject garminEpochs) {
		executorService.submit(() -> processEpochs(AuthUtil.getAuthToken(), garminEpochs));
		return "ok";

	}

	private void processEpochs(String token, GarminEpochsRootObject req) {
		req.getEpochs().stream().forEach(epoch -> {
			Optional<Garmin> garmin = garminRepository.findByGarminUserId(epoch.getUserId());
			if (garmin.isPresent()) {
				log.info("epoch summaryId : {}", epoch.getSummaryId());
				boolean garminEpochsMetricsExists = garminEpochsMetricsRepository
						.checkExistBySummaryIdAndUserId(epoch.getSummaryId(), epoch.getUserId());
				if (garminEpochsMetricsExists) {
					GarminEpochsMetrics epochsMetrics = garminEpochsMetricsRepository
							.findBySummaryIdAndUserId(epoch.getSummaryId(), epoch.getUserId()).get();
					epochsMetrics.setUser(User.builder().id(garmin.get().getUser().getId()).build());
					epochsMetrics.setUserId(garmin.get().getGarminUserId());
					epochsMetrics.setUserAccessToken(garmin.get().getAccessToken());
					epochsMetrics.setActiveKilocalories(epoch.getActiveKilocalories());
					epochsMetrics.setSteps(epoch.getSteps());
					epochsMetrics.setDistanceInMeters(epoch.getDistanceInMeters());
					epochsMetrics.setDurationInSeconds(epoch.getDurationInSeconds());
					epochsMetrics.setActiveTimeInSeconds(epoch.getActiveTimeInSeconds());
					epochsMetrics.setStartTimeInSeconds(epoch.getStartTimeInSeconds());
					epochsMetrics.setStartTimeOffsetInSeconds(epoch.getStartTimeOffsetInSeconds());

					garminEpochsMetricsRepository.save(epochsMetrics);
				} else {
					epoch.setUser(User.builder().id(garmin.get().getUser().getId()).build());
					garminEpochsMetricsRepository.save(epoch);
				}
			}
		});
		List<Long> uniqueEpochSec = getUniqueStartTimes(req.getEpochs());
		Optional<String> garminUserId = getFirstUserId(req.getEpochs());
		Long offsetSeconds = getFirstOffsetOrZero(req.getEpochs());
		if (garminUserId.isPresent()) {
			Optional<Garmin> garmin = garminRepository.findByGarminUserId(garminUserId.get());
			if (garmin.isPresent()) {
				for (Long epochSecond : uniqueEpochSec) {
					try {
						log.info("Unique epoch : {}", epochSecond);
						List<GarminEpochsMetrics> matchingRecords = garminEpochsMetricsRepository
								.findByStartTimeInSecondsAndUserId(epochSecond, garminUserId.get());

						int totalSteps = matchingRecords.stream().mapToInt(GarminEpochsMetrics::getSteps).sum();
						int totalActiveCalories = matchingRecords.stream().mapToInt(GarminEpochsMetrics::getActiveKilocalories)
								.sum();
						double totalDistance = matchingRecords.stream().mapToDouble(GarminEpochsMetrics::getDistanceInMeters).sum();
						long totalActiveTime = matchingRecords.stream().mapToLong(GarminEpochsMetrics::getActiveTimeInSeconds)
								.sum();

						log.info("Unique epoch :: {}, totalSteps {}, totalActiveCalories {},totalDistance:{} ", epochSecond,
								totalSteps, totalActiveCalories, totalDistance);
						String formattedDate = getFormattedDate(epochSecond, offsetSeconds);
						LocalDateTime localDateTime = resolveDateTime(formattedDate);
						LocalDateTime fromMinute = localDateTime.truncatedTo(ChronoUnit.MINUTES)
								.minusMinutes(localDateTime.getMinute() % 5);

						GarminAggregatedData aggregatedData = findAggregated(garmin.get().getUser().getId(), fromMinute);
						aggregatedData.setActiveKilocalories(totalActiveCalories);
						aggregatedData.setSteps(totalSteps);
						aggregatedData.setDistanceInMeters(totalDistance);
						aggregatedData.setActiveTimeInSeconds(totalActiveTime);
						aggregatedData.setStartTimeInSeconds(epochSecond);
						aggregatedData.setStartTimeOffsetInSeconds(offsetSeconds);
						saveAggregatedData(aggregatedData, token);

					} catch (Exception e) {
						log.error("Failed to process epochSecond {} for userId {}: {}", epochSecond, garmin.get().getUser().getId(),
								e.getMessage(), e);
					}

				}
			}
		}
	}

	private List<Long> getUniqueStartTimes(List<GarminEpochsMetrics> epochRecords) {
		return epochRecords.stream().map(GarminEpochsMetrics::getStartTimeInSeconds).distinct().sorted() // Optional: sort
				.collect(Collectors.toList());
	}

	private Optional<String> getFirstUserId(List<GarminEpochsMetrics> epochRecords) {
		return epochRecords.stream().map(GarminEpochsMetrics::getUserId).findFirst();
	}

	private long getFirstOffsetOrZero(List<GarminEpochsMetrics> epochRecords) {
		return epochRecords.stream().map(GarminEpochsMetrics::getStartTimeOffsetInSeconds).findFirst().orElse(0L);
	}

	private GarminAggregatedData findAggregated(Long userId, LocalDateTime time) {

		RLock lock = redissonClient.getLock("GarminAggregatedReadLock-" + userId);
		try {
			lock.lock(3, TimeUnit.SECONDS);

			return garminAggregatedDataRepository.findByUserIdAndTime(userId, time).orElseGet(() -> {
				GarminAggregatedData data = new GarminAggregatedData();
				data.setUser(User.builder().id(userId).build());
				data.setLocalDataTime(time);
				return data;
			});

		} catch (Exception e) {
			log.error("Error processing garmin aggregaated read for userId {}: {}", userId, e.getMessage());
		} finally {
			if (Objects.nonNull(lock) && lock.isLocked() && lock.isHeldByCurrentThread()) {
				lock.unlock();
				log.info("Released lock for userId: {}", userId);
			}
		}

		return null;

	}

	private void saveAggregatedData(GarminAggregatedData data, String token) {

		RLock lock = redissonClient.getLock("GarminAggregatedWriteLock-" + data.getUser().getId());
		try {
			lock.lock(3, TimeUnit.SECONDS);

			data = garminAggregatedDataRepository.save(data);
			sendSummarisedEventData(data, token);

		} catch (Exception e) {
			log.error("Error processing garmin aggregaated for userId {}: {}", data.getUser().getId(), e.getMessage());
		} finally {
			if (Objects.nonNull(lock) && lock.isLocked() && lock.isHeldByCurrentThread()) {
				lock.unlock();
				log.info("Released lock for userId: {}", data.getUser().getId());
			}
		}

	}

	private void sendSummarisedEventData(GarminAggregatedData data, String token) {

		log.info("Garmin send data to summarised processor userId:{}, time:{}", data.getUser().getId(),
				data.getLocalDataTime().toString());

		SummarisedEventData summarisedEventData = SummarisedEventData.builder().userId(data.getUser().getId())
				.source("GARMIN").sourceType("WEARABLES").localTime(true).localDateTime(localToString(data.getLocalDataTime()))
				.calories(Double.valueOf(data.getActiveKilocalories())).steps(Long.valueOf(data.getSteps()))
				.distance(data.getDistanceInMeters()).duration(data.getWorkoutDurationInSeconds()).heartRate(data.getAvgBpm())
				.restingHeartRate(data.getRestingHearRate()).build();

		Event<SummarisedEventData> eventData = Event.<SummarisedEventData>builder().name("send-summarised-data")
				.token(token).data(summarisedEventData).build();

		kafkaUtil.sendMessage(healthFileSummarisedDataUpdateKafkaTopic, data.getUser().getId().toString(), eventData);
	}

	private LocalDateTime resolveDateTime(String localTime) {
		String normalizedInput = localTime.trim().contains(" ") ? localTime : localTime + " 00:00:00";
		DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
		return LocalDateTime.parse(normalizedInput, formatter);
	}

	private String localToString(LocalDateTime dateTime) {
		DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
		return dateTime.format(formatter);
	}

}
