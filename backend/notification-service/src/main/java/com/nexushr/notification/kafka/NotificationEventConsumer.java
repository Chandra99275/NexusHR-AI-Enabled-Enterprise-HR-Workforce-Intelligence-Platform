package com.nexushr.notification.kafka;

import com.nexushr.notification.model.NotificationEvent;
import com.nexushr.notification.service.NotificationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class NotificationEventConsumer {


private final NotificationService notificationService;

@RetryableTopic(
        attempts = "3",
        backoff = @Backoff(delay = 1000, multiplier = 2),
        topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE,
        dltStrategy = org.springframework.kafka.retrytopic.DltStrategy.ALWAYS_RETRY_ON_ERROR
)
@KafkaListener(topics = "hr.leave.approved", groupId = "notification-service")
public void onLeaveApproved(String payload) {

    log.info("Received leave.approved event: {}", payload);

    NotificationEvent event = NotificationEvent.builder()
            .type(NotificationEvent.NotificationType.LEAVE_APPROVED)
            .channel(NotificationEvent.NotificationChannel.EMAIL)
            .subject("Leave Request Approved")
            .body("Your leave request has been approved by your manager.")
            .build();

    notificationService.dispatch(event);
}

@KafkaListener(topics = "hr.leave.rejected", groupId = "notification-service")
public void onLeaveRejected(String payload) {

    log.info("Received leave.rejected event: {}", payload);

    NotificationEvent event = NotificationEvent.builder()
            .type(NotificationEvent.NotificationType.LEAVE_REJECTED)
            .channel(NotificationEvent.NotificationChannel.EMAIL)
            .subject("Leave Request Rejected")
            .body("Your leave request has been rejected.")
            .build();

    notificationService.dispatch(event);
}

@KafkaListener(topics = "hr.payroll.completed", groupId = "notification-service")
public void onPayrollCompleted(String payload) {

    log.info("Received payroll.completed event: {}", payload);

    NotificationEvent event = NotificationEvent.builder()
            .type(NotificationEvent.NotificationType.PAYROLL_PROCESSED)
            .channel(NotificationEvent.NotificationChannel.EMAIL)
            .subject("Payslip Available")
            .body("Your payslip for this month is now available.")
            .build();

    notificationService.dispatch(event);
}

@KafkaListener(topics = "hr.review.submitted", groupId = "notification-service")
public void onReviewSubmitted(String payload) {

    log.info("Received review.submitted event: {}", payload);

    NotificationEvent event = NotificationEvent.builder()
            .type(NotificationEvent.NotificationType.REVIEW_SUBMITTED)
            .channel(NotificationEvent.NotificationChannel.IN_APP)
            .subject("Performance Review Submitted")
            .body("A performance review has been submitted for your approval.")
            .build();

    notificationService.dispatch(event);
}

@KafkaListener(topics = "hr.attrition.alert", groupId = "notification-service")
public void onAttritionAlert(String payload) {

    log.info("Received attrition.alert event: {}", payload);

    NotificationEvent event = NotificationEvent.builder()
            .type(NotificationEvent.NotificationType.SYSTEM_ALERT)
            .channel(NotificationEvent.NotificationChannel.EMAIL)
            .subject("High Attrition Risk Alert")
            .body("An employee has been flagged as high attrition risk.")
            .build();

    notificationService.dispatch(event);
}

}
