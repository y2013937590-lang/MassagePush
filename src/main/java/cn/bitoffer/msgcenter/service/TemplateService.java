package cn.bitoffer.msgcenter.service;

import cn.bitoffer.msgcenter.model.TemplateModel;

public interface TemplateService {

    String createTemplate(TemplateModel templateModel);

    void deleteTemplate(String templateID);

    void updateTemplate(TemplateModel templateModel);

    TemplateModel getTemplate(String templateID);

    TemplateModel getTemplateWithCache(String templateID);
}
