from constructs import Construct
from aws_cdk import (
    Duration,
    aws_sqs as _sqs,
    aws_cloudwatch as _cloudwatch,
)
from typing import Optional

class SchedulersDLQConstruct(Construct):
    """
    Creates Dead-Letter-Queues (DLQs) and alarms for scheduler jobs.
    Jobs are defined in configuration/schedulers_dlq.py
    """
    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        stage: str,
        lambda_manager,
    ):
        super().__init__(scope, construct_id)

        self.dlqs: dict[str, _sqs.Queue] = {}
        self.stage = stage

        from its4us_cdk.configuration.schedulers_dlq import SCHEDULER_DLQ

        for config in SCHEDULER_DLQ:

            lambda_fn = lambda_manager.get(config.lambda_id)
            if not lambda_fn:
                print(f"Warning: Lambda {config.lambda_id} not found for DLQ")
                continue

            # create DLQ
            sqs_dlq = self._create_dlq(config)
            self.dlqs[config.lambda_id] = sqs_dlq


    def _create_dlq(self, config) -> _sqs.Queue:
        """Create a single DLQ for a given scheduler group."""    
            
        scheduled_dlq = _sqs.Queue(
            self,
            f"{config.dlq_name}{self.stage.title()}",
            retention_period=Duration.days(14),
        )

        _cloudwatch.Alarm(
            self,
            f"{config.alarm_name}{self.stage.title()}",
            metric=scheduled_dlq.metric_approximate_number_of_messages_visible(),
            threshold=1,
            evaluation_periods=1,
            treat_missing_data=_cloudwatch.TreatMissingData.NOT_BREACHING,
        )

        return scheduled_dlq


    def get(self, lambda_id: str) -> Optional[_sqs.Queue]:
        """Get a DLQ by Lambda ID."""
        return self.dlqs.get(lambda_id)
