package com.fulan.ods.dao;

import com.fulan.ods.model.OriginalMessage;

import java.util.List;

public interface IOriginalMessageDao{

    boolean saveMessageList(List<OriginalMessage> OriginalMessage);
    boolean saveMessage(OriginalMessage OriginalMessage);
    void bakjson(OriginalMessage OriginalMessage);
    void bakExceptionJson(OriginalMessage OriginalMessage);
}
