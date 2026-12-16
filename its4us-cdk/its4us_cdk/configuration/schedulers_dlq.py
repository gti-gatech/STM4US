from dataclasses import dataclass


@dataclass
class SchedulerDLQ:
    """Configuration for a scheduler DLQ and Alarm."""
    lambda_id: str
    description: str
    dlq_name: str
    alarm_name: str
    

# Define your DLQ jobs here
SCHEDULER_DLQ = [

    # waze ingestion scheduler DLQ
    SchedulerDLQ(
        lambda_id="import-waze",
        description="DLQ for Waze related schedulers",
        dlq_name="ImportWazeSchedulerDLQ",
        alarm_name="ImportWazeSchedulerAlarm",
     ),
    
    # navigator ingestion scheduler DLQ
    SchedulerDLQ(
        lambda_id="import-navigator",
        description="DLQ for NaviGAtor related schedulers",
        dlq_name="ImportNavigatorSchedulerDLQ",
        alarm_name="ImportNavigatorSchedulerAlarm",
    ),

    # Arcadis data retrieval scheduler DLQ
    SchedulerDLQ(
        lambda_id="retrieve-pmd-arcadis",
        description="DLQ for Arcadis data retrieval scheduler",
        dlq_name="RetrieveArcadisDataSchedulerDLQ",
        alarm_name="RetrieveArcadisDataSchedulerAlarm",
    ),

    # performance metrics calculation scheduler DLQ
    SchedulerDLQ(
        lambda_id="calculate-performance-metrics",
        description="DLQ for PMD calculation scheduler",
        dlq_name="CalculatePMDSchedulerDLQ",
        alarm_name="CalculatePMDSchedulerAlarm",
    ),

    # performance metrics aggregation scheduler DLQ
    SchedulerDLQ(
        lambda_id="aggregate-performance-metrics",
        description="DLQ for PMD metrics aggregation scheduler",
        dlq_name="AggregatePMDSchedulerDLQ",
        alarm_name="AggregatePMDSchedulerAlarm",
    ),

    # Arcadis data deletion scheduler DLQ
    SchedulerDLQ(
        lambda_id="delete-pmd-arcadis",
        description="DLQ for Arcadis data deletion scheduler",
        dlq_name="DeleteArcadisDataSchedulerDLQ",
        alarm_name="DeleteArcadisDataSchedulerAlarm",
    ),

    # bulk load tracker scheduler DLQ
    SchedulerDLQ(
        lambda_id="bulk-load-tracker",
        description="DLQ for bulk load tracker scheduler",
        dlq_name="BulkLoadTrackerSchedulerDLQ",
        alarm_name="BulkLoadTrackerSchedulerAlarm",
    ),

]
