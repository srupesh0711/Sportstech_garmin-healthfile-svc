package com.sportstech.garmin.service.impl;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

import org.springframework.beans.BeanUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import com.sportstech.config.model.Event;
import com.sportstech.config.util.AuthUtil;
import com.sportstech.config.util.KafkaUtil;
import com.sportstech.garmin.repository.GarminActivityLogRepository;
import com.sportstech.garmin.repository.GarminDailyMetricsRepository;
import com.sportstech.garmin.repository.GarminDeletedUserActivityLogRepository;
import com.sportstech.garmin.repository.GarminRepository;
import com.sportstech.garmin.repository.GarminSleepDataRepository;
import com.sportstech.garmin.service.WebhookService;
import com.sportstech.model.healthfile.HealthFileData;
import com.sportstech.model.healthfile.dto.SleepDataDTO;
import com.sportstech.model.healthfile.garmin.Garmin;
import com.sportstech.model.healthfile.garmin.GarminActivities;
import com.sportstech.model.healthfile.garmin.GarminActivityLog;
import com.sportstech.model.healthfile.garmin.GarminDailiesRootObject;
import com.sportstech.model.healthfile.garmin.GarminDailyMetrics;
import com.sportstech.model.healthfile.garmin.GarminDeletedUserActivityLog;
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
	private KafkaUtil kafkaUtil;

	@Value("${kafka.topic.health.file.data.processor}")
	private String healthFileDataUpdateTopic;

	@Value("${kafka.topic.health.file.summarised.data.processor}")
	private String healthFileSummarisedDataUpdateKafkaTopic;

	private final ExecutorService executorService = Executors.newFixedThreadPool(10);

	@Override
	public String getGarminActivities(GarminActivities activities) {
		executorService.submit(() -> processWebhookData(activities));
		return "ok";
	}

	private void processWebhookData(GarminActivities activities) {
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
			garminActivityLogRepository.saveAll(validActivityLogs);
		}

		if (!deletedActivityLogs.isEmpty()) {
			garminDeletedUserActivityLogRepository.saveAll(deletedActivityLogs);
		}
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
						.checkIfGarmingDailyMetricsExistsByDateAndUserId(daily.getCalendarDate(), daily.getUserId());
				GarminDailyMetrics updatedOrNewDailyMetrics = null;
				if (garminDailyMetricsExists) {
					GarminDailyMetrics dailyMetrics = garminDailiesRepository
							.getGarminDailyMetricsByUserIdAndDate(daily.getCalendarDate(), daily.getUserId()).get();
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
					updatedOrNewDailyMetrics = garminDailiesRepository.save(dailyMetrics);
				} else {
					daily.setUser(User.builder().id(garmin.get().getUser().getId()).build());
					daily.setIncomingDataCount(1);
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

				String formattedDate = getFormattedDate(updatedOrNewDailyMetrics.getStartTimeInSeconds(),
						updatedOrNewDailyMetrics.getStartTimeOffsetInSeconds());
				Long time = updatedOrNewDailyMetrics.getStartTimeInSeconds()
						+ updatedOrNewDailyMetrics.getStartTimeOffsetInSeconds();

				Long duration = null;
				Double calories = null;
				Long steps = null;
				Double distance = null;

				if (garminDailyMetricsExists) {
					duration = updatedOrNewDailyMetrics.getDurationInSeconds() - daily.getDurationInSeconds();
					calories = Double.valueOf(updatedOrNewDailyMetrics.getActiveKilocalories() - daily.getActiveKilocalories());
					steps = Long.valueOf(updatedOrNewDailyMetrics.getSteps() - daily.getSteps());
					distance = updatedOrNewDailyMetrics.getDistanceInMeters() - daily.getDistanceInMeters();
				} else {
					duration = daily.getDurationInSeconds();
					calories = Double.valueOf(daily.getActiveKilocalories());
					steps = Long.valueOf(daily.getSteps());
					distance = daily.getDistanceInMeters();
				}

				SummarisedEventData summarisedEventData = SummarisedEventData.builder().userId(garmin.get().getUser().getId())
						.source("GARMIN").sourceType("WEARABLES").localTime(true).time(time).localDateTime(formattedDate)
						.duration(duration).calories(calories).steps(steps).distance(distance)
						.heartRate(Double.valueOf(updatedOrNewDailyMetrics.getAverageHeartRateInBeatsPerMinute()))
						.sleepData(sleepDataDtoList).build();

				Event<SummarisedEventData> eventData = Event.<SummarisedEventData>builder().name("send-summarised-data")
						.token(AuthUtil.getAuthToken()).data(summarisedEventData).build();

				kafkaUtil.sendMessage(healthFileSummarisedDataUpdateKafkaTopic,
						updatedOrNewDailyMetrics.getUser().getId().toString(), eventData);
			}

			// else {
			// // TODO: (remove) The below builder is only for local purpose
			// daily.setUser(User.builder().id(1l).build());
			// garminDailiesRepository.save(daily);
			// }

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

}
