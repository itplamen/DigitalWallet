package com.itplamen.digitalwallet.platform.messaging.recovery;

import org.aopalliance.intercept.MethodInterceptor;
import org.aopalliance.intercept.MethodInvocation;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.aop.framework.autoproxy.AbstractBeanFactoryAwareAdvisingPostProcessor;
import org.springframework.aop.support.DefaultPointcutAdvisor;
import org.springframework.aop.support.annotation.AnnotationMatchingPointcut;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.kafka.annotation.KafkaListener;
import reactor.core.publisher.Mono;

public class KafkaListenerRecoveryPostProcessor extends AbstractBeanFactoryAwareAdvisingPostProcessor {

    private final ObjectProvider<FailedEventRecovery> failedEventRecovery;

    public KafkaListenerRecoveryPostProcessor(ObjectProvider<FailedEventRecovery> failedEventRecovery) {
        this.failedEventRecovery = failedEventRecovery;
        this.advisor = new DefaultPointcutAdvisor(
                AnnotationMatchingPointcut.forMethodAnnotation(KafkaListener.class),
                (MethodInterceptor) this::withRecovery);
        setProxyTargetClass(true);
        setOrder(LOWEST_PRECEDENCE - 1);
    }

    private Object withRecovery(MethodInvocation invocation) throws Throwable {
        ConsumerRecord<?, ?> record = (ConsumerRecord<?, ?>) invocation.getArguments()[0];
        return failedEventRecovery.getObject().recover(record, (Mono<?>) invocation.proceed());
    }
}
