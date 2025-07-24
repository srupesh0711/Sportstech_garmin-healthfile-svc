package com.sportstech.garmin.repository;

import java.util.Date;
import java.util.Optional;

import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.data.rest.core.annotation.RepositoryRestResource;

import com.sportstech.config.jpa.repository.SportstechRepository;
import com.sportstech.model.healthfile.garmin.GarminDailyMetrics;

@RepositoryRestResource(exported = false)
public interface GarminDailyMetricsRepository extends SportstechRepository<GarminDailyMetrics, Long> {

	@Query(value = "SELECT COUNT(*) > 0 FROM garmin_daily_metrics WHERE calendar_date = :date AND garmin_user_id = :garminUserId", nativeQuery = true)
	boolean checkIfGarmingDailyMetricsExistsByDateAndUserId(@Param("date") Date date,
			@Param("garminUserId") String garminUserId);

	@Query(value = "SELECT * FROM garmin_daily_metrics WHERE calendar_date = :date AND garmin_user_id = :garminUserId", nativeQuery = true)
	Optional<GarminDailyMetrics> getGarminDailyMetricsByUserIdAndDate(@Param("date") Date date,
			@Param("garminUserId") String garminUserId);

	@Query(value = "SELECT COUNT(*) > 0 FROM garmin_daily_metrics WHERE data_received_time = :dataReceivedTime AND user_id = :userId", nativeQuery = true)
	boolean checkIfGarmingDailyMetricsExistsByUserIdAndDataReceivedTime(@Param("dataReceivedTime") Long dataReceivedTime,
			@Param("userId") Long userId);

	@Query(value = "SELECT * FROM garmin_daily_metrics WHERE data_received_time = :dataReceivedTime AND user_id = :userId", nativeQuery = true)
	Optional<GarminDailyMetrics> getByUserIdAndDataReceivedTime(@Param("dataReceivedTime") Long dataReceivedTime,
			@Param("userId") Long userId);

}
