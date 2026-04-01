package cn.bitoffer.msgcenter.controller;

import cn.bitoffer.common.model.BaseModel;
import cn.bitoffer.common.model.ResponseEntity;
import cn.bitoffer.msgcenter.model.TemplateModel;
import cn.bitoffer.msgcenter.model.dto.DltMsgReq;
import cn.bitoffer.msgcenter.model.dto.DltReplayReq;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import cn.bitoffer.msgcenter.tools.MsgRecordService;
import cn.bitoffer.msgcenter.tools.DltMessageService;
import cn.bitoffer.msgcenter.tools.DltReplayService;
import cn.bitoffer.msgcenter.service.SendMsgService;
import cn.bitoffer.msgcenter.service.TemplateService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.*;

import javax.annotation.Resource;
import java.util.List;

/**
 * web服务接口：http 接口
 **/

@RestController
@RequestMapping("/msg")
@Slf4j
public class MsgCenterController {

    @Resource
    private TemplateService templateService;

    @Resource
    private SendMsgService sendMsgService;

    @Resource
    private MsgRecordService msgRecordService;

    @Resource
    private DltMessageService dltMessageService;

    @Resource
    private DltReplayService dltReplayService;

    @PostMapping(value = "/create_template")
    public ResponseEntity<String> createTemplate(@RequestBody TemplateModel templateModel){
        String templateId = templateService.CreateTemplate(templateModel);
        return ResponseEntity.ok(templateId);
    }

    @GetMapping(value = "/get_template")
    public ResponseEntity<TemplateModel> getTemplate(@RequestParam(value = "templateId") String templateId){
        TemplateModel templateModel= templateService.GetTemplateWithCache(templateId);
        return ResponseEntity.ok(templateModel);
    }

    @PostMapping(value = "/update_template")
    public ResponseEntity<Void> updateTemplate(@RequestBody TemplateModel templateModel){
        templateService.UpdateTemplate(templateModel);
        return ResponseEntity.ok();
    }

    @PostMapping(value = "/del_template")
    public ResponseEntity<Void> delTemplate(@RequestParam(value = "templateId") String templateId){
        templateService.DeleteTemplate(templateId);
        return ResponseEntity.ok();
    }

    @PostMapping(value = "/send_msg")
    public ResponseEntity<String> send_msg(@RequestBody SendMsgReq sendMsgReq){
        String msgId = sendMsgService.SendMsg(sendMsgReq);
        return ResponseEntity.ok(msgId);
    }

    @GetMapping(value = "/get_msg_record")
    public ResponseEntity<BaseModel> getMsgRecord(@RequestParam(value = "msgId") String msgId){
        BaseModel msgRecordModel= msgRecordService.GetMsgRecordWithCache(msgId);
        return ResponseEntity.ok(msgRecordModel);
    }

    @GetMapping(value = "/get_dlt_record")
    public ResponseEntity<DltMsgReq> getDltRecord(@RequestParam(value = "msgId") String msgId){
        return ResponseEntity.ok(dltMessageService.getByMsgId(msgId));
    }

    @GetMapping(value = "/list_dlt_records")
    public ResponseEntity<List<DltMsgReq>> listDltRecords(@RequestParam(value = "limit", defaultValue = "20") int limit){
        return ResponseEntity.ok(dltMessageService.listRecent(limit));
    }

    @PostMapping(value = "/replay_dlt")
    public ResponseEntity<DltMsgReq> replayDlt(@RequestBody DltReplayReq replayReq){
        boolean immediate = replayReq.getImmediate() == null || replayReq.getImmediate();
        return ResponseEntity.ok(dltReplayService.replay(replayReq.getMsgId(), immediate));
    }
}
