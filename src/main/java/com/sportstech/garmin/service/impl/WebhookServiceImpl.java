package com.sportstech.garmin.service.impl;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import com.sportstech.config.model.Event;
import com.sportstech.config.util.KafkaUtil;
import com.sportstech.garmin.repository.GarminActivityLogRepository;
import com.sportstech.garmin.repository.GarminRepository;
import com.sportstech.garmin.service.WebhookService;
import com.sportstech.model.healthfile.HealthFileData;
import com.sportstech.model.healthfile.garmin.Garmin;
import com.sportstech.model.healthfile.garmin.GarminActivities;
import com.sportstech.model.healthfile.garmin.GarminActivityLog;

@Service
public class WebhookServiceImpl implements WebhookService {

	@Autowired
	private GarminActivityLogRepository garminActivityLogRepository;

	@Autowired
	private GarminRepository garminRepository;

	@Autowired
	private KafkaUtil kafkaUtil;

	@Value("${kafka.topic.health.file.data.processor}")
	private String healthFileDataUpdateTopic;

	@Override
	public String getGarminActivities(GarminActivities activities) {

		List<GarminActivityLog> activityLogs = activities.getActivities();
		activityLogs = activityLogs.stream().map(activity -> {
			Optional<Garmin> device = garminRepository.findByGarminUserIdAndStatus(activity.getUserId(), "ACTIVE");
			if (device.isPresent()) {
				activity.setUser(device.get().getUser());
			}
			return activity;
		}).collect(Collectors.toList());
		garminActivityLogRepository.saveAll(activityLogs);
		sendFormattedData(activityLogs);
		return "ok";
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
			kafkaUtil.sendMessage(healthFileDataUpdateTopic, event);
		});
	}

}
