package com.sportstech.garmin.service.impl;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

import org.springframework.beans.BeanUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import com.sportstech.config.model.Event;
import com.sportstech.config.util.KafkaUtil;
import com.sportstech.garmin.repository.GarminActivityLogRepository;
import com.sportstech.garmin.repository.GarminDeletedUserActivityLogRepository;
import com.sportstech.garmin.repository.GarminRepository;
import com.sportstech.garmin.service.WebhookService;
import com.sportstech.model.healthfile.HealthFileData;
import com.sportstech.model.healthfile.garmin.Garmin;
import com.sportstech.model.healthfile.garmin.GarminActivities;
import com.sportstech.model.healthfile.garmin.GarminActivityLog;
import com.sportstech.model.healthfile.garmin.GarminDeletedUserActivityLog;

@Service
public class WebhookServiceImpl implements WebhookService {

	@Autowired
	private GarminActivityLogRepository garminActivityLogRepository;

	@Autowired
	private GarminDeletedUserActivityLogRepository garminDeletedUserActivityLogRepository;

	@Autowired
	private GarminRepository garminRepository;

	@Autowired
	private KafkaUtil kafkaUtil;

	@Value("${kafka.topic.health.file.data.processor}")
	private String healthFileDataUpdateTopic;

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
			data.setSourceType("EXTERNAL");
			data.setUser(activity.getUser());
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

}
