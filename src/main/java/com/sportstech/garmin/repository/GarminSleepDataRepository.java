package com.sportstech.garmin.repository;

import java.util.Date;
import java.util.List;

import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.data.rest.core.annotation.RepositoryRestResource;

import com.sportstech.config.jpa.repository.SportstechRepository;
import com.sportstech.model.healthfile.garmin.GarminSleepData;

@RepositoryRestResource(exported = false)
public interface GarminSleepDataRepository extends SportstechRepository<GarminSleepData, Long> {

	@Query(value = "SELECT * FROM garmin_sleep_data WHERE calendar_date = :date AND garmin_user_id = :garminUserId", nativeQuery = true)
	List<GarminSleepData> getGarminSleepDataByUserIdAndDate(@Param("date") Date date,
			@Param("garminUserId") String garminUserId);

	@Query(value = "SELECT * FROM garmin_sleep_data WHERE garmin_daily_metrics_id = :garminDailyMetricsId", nativeQuery = true)
	List<GarminSleepData> getGarminSleepDataByDailyMetricsId(@Param("garminDailyMetricsId") Long garminDailyMetricsId);

}
