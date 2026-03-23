alter table `t_msg_queue_low`
    add column `send_timestamp` bigint(20) null comment '原始发送时间，定时消息透传';

alter table `t_msg_queue_middle`
    add column `send_timestamp` bigint(20) null comment '原始发送时间，定时消息透传';

alter table `t_msg_queue_high`
    add column `send_timestamp` bigint(20) null comment '原始发送时间，定时消息透传';

alter table `t_msg_queue_retry`
    add column `send_timestamp` bigint(20) null comment '原始发送时间，定时消息透传';
