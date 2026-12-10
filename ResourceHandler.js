var util = require("util");
var redisHandler = require("./RedisHandler.js");
var dashboardEventHandler = require("./DashboardEventHandler");
var EventEmitter = require("events").EventEmitter;
var sortArray = require("./CommonMethods.js");
var restClientHandler = require("./RestClient.js");
var logger = require("dvp-common/LogHandler/CommonLogHandler.js").logger;
var config = require("config");
var validator = require("validator");
var resourceService = require("./services/resourceService");
var resourceStateMapper = require("./ResourceStateMapper");
var deepcopy = require("deepcopy");
var commonMethods = require("./CommonMethods");
var notificationService = require("./services/notificationService");
var deepcopy = require("deepcopy");
var moment = require("moment");
var async = require("async");
var ardsMonitoringService = require("./services/ardsMonitoringService");
var scheduleWorkerHandler = require("./ScheduleWorkerHandler");

// ---------------------------------------------------------------------------
// Manual ACW end
// For CALL slots, After Call Work (AfterWork) never ends automatically.
// The slot goes back to Available only when the agent ends ACW through
// PUT .../concurrencyslot/session/:sessionid with State "Available" and one
// of the reasons below.
// ---------------------------------------------------------------------------
var MANUAL_ACW_END_REASONS = ["acw ends", "end acw by agent"];
var MANUAL_ACW_END_CALLING_PARTY = "EndAcw";

// Fallback in case the agent's ACW-end request never arrives (network
// error or delay):
//  1. When the configured ACW time ends -> switch the slot to Available.
//  2. MANUAL_ACW_FALLBACK_VERIFY_MS later -> check the agent:
//       online     -> if the slot is still not Available, switch it again
//       not online -> set the agent to Offline mode (and free the slot if
//                     it is still not Available)
// If the agent extended ACW with Freeze, nothing is switched at ACW end.
// When MaxFreezeTime is over (counted from FreezeStartTime) the agent is
// checked first: online -> slot Available; not online -> Offline mode and
// slot freed. The 5 second check then runs as above.
var MANUAL_ACW_FALLBACK_CALLING_PARTY = "AcwFallback";
var MANUAL_ACW_FALLBACK_VERIFY_MS = 5000;
var DEFAULT_ACW_TIME_SECONDS = 10;
var MANUAL_ACW_FALLBACK_MAX_ATTEMPTS = 3;

// Time left (ms) until MaxFreezeTime is over. If the slot has no
// FreezeStartTime (frozen before this version), MaxFreezeTime is counted
// from the first check, so alreadyWaited = true means it is over.
var GetFreezeRemainingMs = function (slotObj, alreadyWaited) {
  var maxFreezeMs = (parseInt(slotObj.MaxFreezeTime) || 0) * 1000;
  var freezeStart = slotObj.FreezeStartTime
    ? Date.parse(slotObj.FreezeStartTime)
    : NaN;
  if (isNaN(freezeStart)) {
    return alreadyWaited ? 0 : maxFreezeMs;
  }
  return Math.max(0, freezeStart + maxFreezeMs - Date.now());
};

var IsManualAcwEndOnly = function (handlingType) {
  return !!handlingType && handlingType.toString().toLowerCase() === "call";
};

var IsManualAcwEndReason = function (reason) {
  return (
    !!reason &&
    MANUAL_ACW_END_REASONS.indexOf(reason.toString().trim().toLowerCase()) > -1
  );
};

// Calling parties allowed to move a CALL slot out of AfterWork.
var CanEndManualAcw = function (callingParty) {
  return (
    callingParty === MANUAL_ACW_END_CALLING_PARTY ||
    callingParty === MANUAL_ACW_FALLBACK_CALLING_PARTY
  );
};

var GetAcwTimeoutKey = function (company, tenant, resourceid) {
  return util.format("AcwTimeoutKey:%s:%s:%s", company, tenant, resourceid);
};

// Online check based on the resource data kept in Redis:
// logged in (Resource key exists), still logged in to CALL, and the
// resource state is not Offline / UnRegister.
// callback(isOnline, resourceObj) - resourceObj is null when not logged in.
var IsResourceOnline = function (logKey, company, tenant, resourceid, callback) {
  var resourceKey = util.format("Resource:%s:%s:%s", company, tenant, resourceid);
  var stateKey = util.format("ResourceState:%s:%s:%s", company, tenant, resourceid);

  // Two separate reads (not MGET) so this also works in Redis cluster mode.
  redisHandler.GetObj(logKey, resourceKey, function (err, resourceStr) {
    if (err || !resourceStr) {
      if (err) logger.error(err);
      callback(false, null);
      return;
    }
    redisHandler.GetObj(logKey, stateKey, function (stateErr, stateStr) {
      if (stateErr) logger.error(stateErr);

      var resourceObj = null;
      var stateObj = null;
      try {
        resourceObj = JSON.parse(resourceStr);
        stateObj = stateStr ? JSON.parse(stateStr) : null;
      } catch (ex) {
        logger.error("%s IsResourceOnline parse error :: %s", logKey, ex);
        callback(false, resourceObj);
        return;
      }

      var hasCallTask =
        !!resourceObj &&
        Array.isArray(resourceObj.LoginTasks) &&
        resourceObj.LoginTasks.indexOf("CALL") > -1;
      var stateOnline =
        !!stateObj &&
        stateObj.Mode !== "Offline" &&
        !(stateObj.State === "NotAvailable" && stateObj.Reason === "UnRegister");

      callback(hasCallTask && stateOnline, resourceObj);
    });
  });
};

// Reads the CALL slot and checks it is still in AfterWork for this session.
// callback(slotObj) - slotObj is null when there is nothing left to do.
var GetPendingAcwSlot = function (
  logKey,
  company,
  tenant,
  handlingType,
  resourceid,
  slotid,
  sessionid,
  callback
) {
  var acwTimeoutKey = GetAcwTimeoutKey(company, tenant, resourceid);
  redisHandler.GetObj(logKey, acwTimeoutKey, function (err, record) {
    var acwInfo = null;
    try {
      acwInfo = record ? JSON.parse(record) : null;
    } catch (ex) {
      logger.error(ex);
    }
    // Key removed (agent ended ACW) or replaced by a newer session.
    if (err || !acwInfo || acwInfo.sessionid != sessionid) {
      callback(null);
      return;
    }

    var slotInfokey = util.format(
      "CSlotInfo:%s:%s:%s:%s:%s",
      company,
      tenant,
      resourceid,
      handlingType,
      slotid
    );
    redisHandler.GetObj(logKey, slotInfokey, function (err, slotStr) {
      var slotObj = null;
      try {
        slotObj = slotStr ? JSON.parse(slotStr) : null;
      } catch (ex) {
        logger.error(ex);
      }
      if (
        err ||
        !slotObj ||
        slotObj.State !== "AfterWork" ||
        slotObj.HandlingRequest != sessionid
      ) {
        redisHandler.RemoveObj(logKey, acwTimeoutKey, function () {});
        callback(null);
        return;
      }
      callback(slotObj);
    });
  });
};

// Removes AcwTimeoutKey only if it still belongs to this session.
var RemoveAcwTimeoutKeyForSession = function (logKey, company, tenant, resourceid, sessionid) {
  var acwTimeoutKey = GetAcwTimeoutKey(company, tenant, resourceid);
  redisHandler.GetObj(logKey, acwTimeoutKey, function (err, record) {
    var acwInfo = null;
    try {
      acwInfo = record ? JSON.parse(record) : null;
    } catch (ex) {
      logger.error(ex);
    }
    if (acwInfo && acwInfo.sessionid == sessionid) {
      redisHandler.RemoveObj(logKey, acwTimeoutKey, function () {});
    }
  });
};

// Is the slot still in AfterWork for this session? callback(boolean)
var IsSlotStillInAcw = function (
  logKey,
  company,
  tenant,
  handlingType,
  resourceid,
  slotid,
  sessionid,
  callback
) {
  var slotInfokey = util.format(
    "CSlotInfo:%s:%s:%s:%s:%s",
    company,
    tenant,
    resourceid,
    handlingType,
    slotid
  );
  redisHandler.GetObj(logKey, slotInfokey, function (err, slotStr) {
    var slotObj = null;
    try {
      slotObj = slotStr ? JSON.parse(slotStr) : null;
    } catch (ex) {
      logger.error(ex);
    }
    callback(
      !err &&
        !!slotObj &&
        slotObj.State === "AfterWork" &&
        slotObj.HandlingRequest == sessionid
    );
  });
};

// Switches the slot to Available. Retries (every MANUAL_ACW_FALLBACK_VERIFY_MS)
// until maxAttempts is reached. callback(isDone) is optional.
var ReleaseAcwSlotByFallback = function (
  logKey,
  company,
  tenant,
  handlingType,
  resourceid,
  slotid,
  sessionid,
  attempt,
  maxAttempts,
  callback
) {
  attempt = attempt || 1;
  maxAttempts = maxAttempts || MANUAL_ACW_FALLBACK_MAX_ATTEMPTS;
  callback = callback || function () {};
  UpdateSlotStateAvailable(
    logKey,
    company,
    tenant,
    handlingType,
    resourceid,
    slotid,
    "",
    "AfterWork",
    MANUAL_ACW_FALLBACK_CALLING_PARTY,
    function (err, result) {
      var nothingToDo =
        err && /Already in Available|not in AfterWork/i.test(err.message || "");
      if (!err || nothingToDo) {
        // Key is removed only once the slot has really left AfterWork, so a
        // failed update can still be retried.
        RemoveAcwTimeoutKeyForSession(logKey, company, tenant, resourceid, sessionid);
        logger.info(
          "%s ACW fallback: %s",
          logKey,
          err ? "slot already left AfterWork" : "slot switched to Available"
        );
        callback(true);
        return;
      }

      logger.error(
        "%s ACW fallback: switch slot to Available failed (attempt %d/%d) :: %s",
        logKey,
        attempt,
        maxAttempts,
        err
      );
      if (attempt >= maxAttempts) {
        callback(false);
        return;
      }
      setTimeout(function () {
        IsSlotStillInAcw(
          logKey,
          company,
          tenant,
          handlingType,
          resourceid,
          slotid,
          sessionid,
          function (stillInAcw) {
            if (!stillInAcw) {
              callback(true);
              return;
            }
            ReleaseAcwSlotByFallback(
              logKey,
              company,
              tenant,
              handlingType,
              resourceid,
              slotid,
              sessionid,
              attempt + 1,
              maxAttempts,
              callback
            );
          }
        );
      }, MANUAL_ACW_FALLBACK_VERIFY_MS);
    }
  );
};

// Step 2: runs MANUAL_ACW_FALLBACK_VERIFY_MS after the slot was switched at
// ACW end. Checks the agent and makes sure the slot did not stay in AfterWork.
var VerifyAcwFallback = function (
  logKey,
  company,
  tenant,
  handlingType,
  resourceid,
  slotid,
  sessionid
) {
  IsResourceOnline(logKey, company, tenant, resourceid, function (isOnline, resourceObj) {
    var releaseIfStuck = function () {
      IsSlotStillInAcw(
        logKey,
        company,
        tenant,
        handlingType,
        resourceid,
        slotid,
        sessionid,
        function (stillInAcw) {
          if (!stillInAcw) {
            logger.info("%s ACW fallback check: slot is not in AfterWork, OK", logKey);
            return;
          }
          logger.info("%s ACW fallback check: slot still in AfterWork, switching to Available", logKey);
          ReleaseAcwSlotByFallback(
            logKey,
            company,
            tenant,
            handlingType,
            resourceid,
            slotid,
            sessionid,
            1,
            MANUAL_ACW_FALLBACK_MAX_ATTEMPTS,
            function (isDone) {
              if (!isDone) {
                logger.error(
                  "%s ACW fallback: giving up for session %s, slot stays in AfterWork",
                  logKey,
                  sessionid
                );
              }
            }
          );
        }
      );
    };

    if (isOnline) {
      logger.info("%s ACW fallback check: agent online", logKey);
      releaseIfStuck();
      return;
    }

    if (!resourceObj) {
      // Agent is logged out: no resource state to change.
      logger.info("%s ACW fallback check: agent not logged in", logKey);
      releaseIfStuck();
      return;
    }

    // Agent logged in but not online: switch to Offline mode (the existing
    // offline mechanism: SetResourceState Available / Offline).
    logger.info("%s ACW fallback check: agent not online, switching to Offline mode", logKey);
    resourceStateMapper.SetResourceState(
      logKey,
      resourceObj.Company,
      resourceObj.Tenant,
      resourceObj.BusinessUnit,
      resourceObj.ResourceId,
      resourceObj.UserName,
      "Available",
      "Offline",
      function (err) {
        if (err) {
          // e.g. "Resource already in same mode." when already Offline.
          logger.info("%s ACW fallback check: SetResourceState Offline :: %s", logKey, err.message || err);
        }
        releaseIfStuck();
      }
    );
  });
};

// Runs after MaxFreezeTime is over: check the agent first, then switch.
//   online     -> slot Available
//   not online -> Offline mode, then slot freed
// The 5 second check then makes sure the slot did not stay in AfterWork.
var ReleaseAcwSlotAfterFreeze = function (
  logKey,
  company,
  tenant,
  handlingType,
  resourceid,
  slotid,
  sessionid
) {
  var scheduleCheck = function () {
    setTimeout(function () {
      try {
        VerifyAcwFallback(logKey, company, tenant, handlingType, resourceid, slotid, sessionid);
      } catch (ex) {
        logger.error("%s ACW fallback check error :: %s", logKey, ex);
      }
    }, MANUAL_ACW_FALLBACK_VERIFY_MS);
  };

  IsResourceOnline(logKey, company, tenant, resourceid, function (isOnline, resourceObj) {
    if (isOnline || !resourceObj) {
      logger.info(
        "%s ACW fallback: MaxFreezeTime over, agent %s, switching slot to Available",
        logKey,
        isOnline ? "online" : "not logged in"
      );
      ReleaseAcwSlotByFallback(logKey, company, tenant, handlingType, resourceid, slotid, sessionid, 1, 1);
      scheduleCheck();
      return;
    }

    logger.info(
      "%s ACW fallback: MaxFreezeTime over, agent not online, switching to Offline mode",
      logKey
    );
    resourceStateMapper.SetResourceState(
      logKey,
      resourceObj.Company,
      resourceObj.Tenant,
      resourceObj.BusinessUnit,
      resourceObj.ResourceId,
      resourceObj.UserName,
      "Available",
      "Offline",
      function (err) {
        if (err) {
          logger.info("%s ACW fallback: SetResourceState Offline :: %s", logKey, err.message || err);
        }
        ReleaseAcwSlotByFallback(logKey, company, tenant, handlingType, resourceid, slotid, sessionid, 1, 1);
        scheduleCheck();
      }
    );
  });
};

// Step 1: runs when the ACW time ends. If the agent has not ended ACW,
// switch the slot to Available now, then run the check
// MANUAL_ACW_FALLBACK_VERIFY_MS later.
// If the slot is in Freeze, wait until MaxFreezeTime is over instead.
// afterFreeze = true when this run was scheduled for the end of a Freeze.
var RunManualAcwFallback = function (
  logKey,
  company,
  tenant,
  handlingType,
  resourceid,
  slotid,
  sessionid,
  afterFreeze
) {
  GetPendingAcwSlot(
    logKey,
    company,
    tenant,
    handlingType,
    resourceid,
    slotid,
    sessionid,
    function (slotObj) {
      if (!slotObj) {
        logger.info("%s ACW fallback: ACW already ended for session %s", logKey, sessionid);
        return;
      }

      if (slotObj.FreezeAfterWorkTime) {
        var remainingMs = GetFreezeRemainingMs(slotObj, afterFreeze);
        if (remainingMs > 0) {
          // Agent extended ACW with Freeze: do not switch until it is over.
          logger.info(
            "%s ACW fallback: slot in Freeze, switching after MaxFreezeTime (in %d ms)",
            logKey,
            remainingMs
          );
          setTimeout(function () {
            try {
              RunManualAcwFallback(logKey, company, tenant, handlingType, resourceid, slotid, sessionid, true);
            } catch (ex) {
              logger.error("%s ACW fallback error :: %s", logKey, ex);
            }
          }, remainingMs);
          return;
        }
        afterFreeze = true;
      }

      if (afterFreeze) {
        // Freeze is over (or was ended early but ACW was not ended).
        ReleaseAcwSlotAfterFreeze(logKey, company, tenant, handlingType, resourceid, slotid, sessionid);
        return;
      }

      logger.info(
        "%s ACW fallback: ACW time ended without ACW-end request, switching slot to Available now",
        logKey
      );
      // One attempt now; the check below retries if it did not work.
      ReleaseAcwSlotByFallback(logKey, company, tenant, handlingType, resourceid, slotid, sessionid, 1, 1);

      setTimeout(function () {
        try {
          VerifyAcwFallback(logKey, company, tenant, handlingType, resourceid, slotid, sessionid);
        } catch (ex) {
          logger.error("%s ACW fallback check error :: %s", logKey, ex);
        }
      }, MANUAL_ACW_FALLBACK_VERIFY_MS);
    }
  );
};

// Starts the fallback timer for a CALL slot that has just entered AfterWork.
var StartManualAcwFallback = function (
  logKey,
  company,
  tenant,
  handlingType,
  resourceid,
  slotid,
  sessionid
) {
  var slotInfokey = util.format(
    "CSlotInfo:%s:%s:%s:%s:%s",
    company,
    tenant,
    resourceid,
    handlingType,
    slotid
  );
  redisHandler.GetObj(logKey, slotInfokey, function (err, slotStr) {
    var acwTime = DEFAULT_ACW_TIME_SECONDS;
    try {
      var slotObj = slotStr ? JSON.parse(slotStr) : null;
      var configured = slotObj ? parseInt(slotObj.MaxAfterWorkTime) : 0;
      if (configured > 0) acwTime = configured;
    } catch (ex) {
      logger.error(ex);
    }
    var acwTimeMs = acwTime * 1000;

    addAcwProcessingKey(logKey, company, tenant, resourceid, sessionid);
    logger.info(
      "%s ACW fallback scheduled in %d ms for session %s",
      logKey,
      acwTimeMs,
      sessionid
    );
    setTimeout(function () {
      try {
        RunManualAcwFallback(logKey, company, tenant, handlingType, resourceid, slotid, sessionid, false);
      } catch (ex) {
        logger.error("%s ACW fallback error :: %s", logKey, ex);
      }
    }, acwTimeMs);
  });
};

// Ends an ACW freeze but keeps the slot in AfterWork (used for CALL slots,
// where only the agent may end ACW). Expects the slot lock to be held.
var EndSlotFreezeKeepAfterWork = function (
  logKey,
  company,
  tenant,
  resourceid,
  slotInfokey,
  tempObj,
  vid,
  lock,
  callback
) {
  var unlock = function () {
    lock.unlock().catch(function (err) {
      logger.error(err);
    });
  };

  if (!tempObj.FreezeAfterWorkTime) {
    unlock();
    callback(null, "Slot not in Freeze, remains in AfterWork State");
    return;
  }

  var tagMetaKey = util.format("tagMeta:%s", slotInfokey);
  redisHandler.GetObj(logKey, tagMetaKey, function (err, ceTags) {
    if (err || !ceTags) {
      unlock();
      callback(err || new Error("Update Redis tags failed"), null);
      return;
    }
    commonMethods.GetSortedCompanyTagArray(ceTags, function (companyTags) {
      try {
        scheduleWorkerHandler.endFreeze(company, tenant, resourceid, logKey);
      } catch (ex) {
        logger.error("scheduleWorkerHandler.endFreeze Error :: " + ex);
      }

      tempObj.FreezeAfterWorkTime = false;
      var tags = [
        "tenant_" + tempObj.Tenant,
        "handlingType_" + tempObj.HandlingType,
        "state_" + tempObj.State,
        "resourceid_" + tempObj.ResourceId,
        "slotid_" + tempObj.SlotId,
        "handlingrequest_" + tempObj.HandlingRequest,
        "objtype_CSlotInfo",
      ];
      redisHandler.SetObj_V_T(
        logKey,
        slotInfokey,
        JSON.stringify(tempObj),
        companyTags.concat(tags),
        vid,
        function (err, reply) {
          logger.info(
            "%s Finished EndSlotFreezeKeepAfterWork. Result: %s",
            logKey,
            reply
          );
          if (err) logger.error(err);
          unlock();
          callback(err, reply);
        }
      );
    });
  });
};


var SetProductivityData = function (
  logKey,
  company,
  tenant,
  businessUnit,
  resourceId,
  eventType
) {
  try {
    logger.info("Start SetProductivityData:: eventType: " + eventType);
    var slotInfoTags = [
      "company_" + company,
      "tenant_" + tenant,
      "state_Connected",
      "resourceid_" + resourceId,
    ];
    SearchCSlotByTags(logKey, slotInfoTags, function (err, cslots) {
      if (err) {
        logger.error(err);
      } else {
        var eventTime = new Date().toISOString();
        var tenantInt = parseInt(tenant);
        var companyInt = parseInt(company);
        //var pubMessage;
        var productiveItems = [];
        for (var i in cslots) {
          var cs = cslots[i].Obj;
          if (cs.EnableToProductivity) {
            productiveItems.push(cs);
            logger.info("Found productiveItem: " + cs.HandlingType);
          }
        }
        switch (eventType) {
          case "Connected":
            if (productiveItems.length === 1) {
              //pubMessage = util.format("EVENT:%s:%s:%s:%s:%s:%s:%s:%s:YYYY", tenant, company, "Resource", "Productivity", "StartWorking", resourceId, "param2", resourceId);
              //console.log("Start publish Message: " + pubMessage);
              dashboardEventHandler.PublishEvent(
                "DashBoardEvent",
                tenantInt,
                companyInt,
                businessUnit,
                "Resource",
                "Productivity",
                "StartWorking",
                resourceId,
                "param2",
                resourceId,
                eventTime
              );
            }
            break;
          case "Completed":
            if (productiveItems.length === 0) {
              //pubMessage = util.format("EVENT:%s:%s:%s:%s:%s:%s:%s:%s:YYYY", tenant, company, "Resource", "Productivity", "EndWorking", resourceId, "param2", resourceId);
              //console.log("Start publish Message: " + pubMessage);
              dashboardEventHandler.PublishEvent(
                "DashBoardEvent",
                tenantInt,
                companyInt,
                businessUnit,
                "Resource",
                "Productivity",
                "EndWorking",
                resourceId,
                "param2",
                resourceId,
                eventTime
              );
            }
            break;
          default:
            break;
        }
      }
    });
  } catch (ex) {
    logger.error("SetProductivityData Failed:: " + ex);
  }
};

var PreProcessTaskData = function (accessToken, taskInfos, loginTask) {
  var e = new EventEmitter();
  process.nextTick(function () {
    if (Array.isArray(taskInfos) && taskInfos.length > 0) {
      var count = 0;
      for (var i in taskInfos) {
        var taskInfo = taskInfos[i];
        var attributes = [];
        var validateHandlingType = commonMethods.FilterByID(
          loginTask,
          "Type",
          taskInfo.ResTask.ResTaskInfo.TaskType
        );
        if (validateHandlingType) {
          resourceService.GetResourceAttributeDetails(
            accessToken,
            taskInfo,
            function (resAttErr, resAttRes, resAttObj, reTaskInfo) {
              var task = {
                HandlingType: reTaskInfo.ResTask.ResTaskInfo.TaskType,
                EnableToProductivity: reTaskInfo.ResTask.AddToProductivity,
                NoOfSlots: reTaskInfo.Concurrency,
                RefInfo: reTaskInfo.RefInfo,
              };
              if (resAttErr) {
                count++;
                consile.log(resAttErr);
                e.emit("taskInfo", task, attributes);
                if (taskInfos.length === count) {
                  e.emit("endTaskInfo");
                }
              } else {
                var ppad = PreProcessAttributeData(
                  task.HandlingType,
                  resAttObj.Result.ResResourceAttributeTask
                );
                ppad.on("attributeInfo", function (attribute) {
                  attributes.push(attribute);
                });
                ppad.on("endAttributeInfo", function () {
                  count++;
                  e.emit("taskInfo", task, attributes);
                  if (taskInfos.length === count) {
                    e.emit("endTaskInfo");
                  }
                });
              }
            }
          );
        } else {
          count++;
          if (taskInfos.length === count) {
            e.emit("endTaskInfo");
          }
        }
      }
    } else {
      e.emit("endTaskInfo");
    }
  });

  return e;
};

var PreProcessAttributeData = function (handlingType, attributeInfos) {
  var e = new EventEmitter();
  process.nextTick(function () {
    if (Array.isArray(attributeInfos) && attributeInfos.length > 0) {
      var count = 0;
      for (var i in attributeInfos) {
        var attributeInfo = attributeInfos[i];
        count++;

        if (
          attributeInfo &&
          attributeInfo.Percentage &&
          attributeInfo.Percentage > 0
        ) {
          var attribute = {
            Attribute: attributeInfo.AttributeId.toString(),
            HandlingType: handlingType,
            Percentage: attributeInfo.Percentage,
          };
          e.emit("attributeInfo", attribute);
        }

        if (attributeInfos.length === count) {
          e.emit("endAttributeInfo");
        }
      }
    } else {
      e.emit("endAttributeInfo");
    }
  });

  return e;
};

var PreProcessResourceData = function (
  logKey,
  accessToken,
  preResourceData,
  loginTask,
  callback
) {
  resourceService.GetResourceTaskDetails(
    accessToken,
    preResourceData.ResourceId,
    function (taskErr, taskRes, taskObj) {
      var newAttributeInfo = [];
      if (taskErr) {
        callback(taskErr, taskRes, preResourceData, newAttributeInfo);
      } else {
        if (taskObj.IsSuccess) {
          var pptd = PreProcessTaskData(accessToken, taskObj.Result, loginTask);
          pptd.on("taskInfo", function (taskInfo, attributeInfo) {
            preResourceData.ConcurrencyInfo.push(taskInfo);
            for (var i in attributeInfo) {
              var attrInfo = attributeInfo[i];
              preResourceData.ResourceAttributeInfo.push(attrInfo);
              newAttributeInfo.push(attrInfo);
            }
          });
          pptd.on("endTaskInfo", function () {
            var filteredAttributeInfo = [];

            preResourceData.ResourceAttributeInfo.forEach(function (
              attributeObj
            ) {
              if (filteredAttributeInfo.indexOf(attributeObj) === -1) {
                filteredAttributeInfo.push(attributeObj);
              }
            });
            //preResourceData.ResourceAttributeInfo = commonMethods.UniqueObjectArray(preResourceData.ResourceAttributeInfo, 'Attribute');;
            preResourceData.ResourceAttributeInfo = filteredAttributeInfo;
            callback(null, "", preResourceData, newAttributeInfo);
          });
        } else {
          callback(
            taskObj.Exception,
            taskObj.CustomMessage,
            preResourceData,
            newAttributeInfo
          );
        }
      }
    }
  );
};

var SetConcurrencyInfo = function (data) {
  var e = new EventEmitter();
  process.nextTick(function () {
    if (Array.isArray(data) && data.length > 0) {
      var count = 0;
      for (var i in data) {
        var val = data[i];

        e.emit("concurrencyInfo", val);
        count++;

        if (data.length === count) {
          e.emit("endconcurrencyInfo");
        }
      }
    } else {
      e.emit("endconcurrencyInfo");
    }
  });

  return e;
};

var RemoveConcurrencyInfo = function (logKey, data, callback) {
  if (data && data.length > 0) {
    var count = 0;
    for (var i in data) {
      redisHandler.GetObj(logKey, data[i], function (err, tempObj) {
        if (err) {
          count++;
          if (count === data.length) {
            callback();
          }
        } else {
          var tagMetaKey = util.format("tagMeta:%s", data[i]);
          redisHandler.GetObj(logKey, tagMetaKey, function (err, reTags) {
            if (err) {
              count++;
              if (count === data.length) {
                callback();
              }
            } else {
              if (reTags) {
                commonMethods.ConvertTagStrToArray(reTags, function (
                  slotInfoTags
                ) {
                  var obj = JSON.parse(tempObj);
                  //if (obj.ObjKey.search(/^(ConcurrencyInfo)[^\s]*/) != -1) {
                  //    slotInfoTags = ["company_" + obj.Company, "tenant_" + obj.Tenant, "category_" + obj.Category, "resourceid_" + obj.ResourceId, "objtype_ConcurrencyInfo"];
                  //}
                  //else {
                  //    slotInfoTags = ["company_" + obj.Company, "tenant_" + obj.Tenant, "category_" + obj.Category, "state_" + obj.State, "resourceid_" + obj.ResourceId, "objtype_CSlotInfo", "slotid_" + obj.SlotId];
                  //}
                  redisHandler.RemoveObj_V_T(
                    logKey,
                    obj.ObjKey,
                    slotInfoTags,
                    function (err, result) {
                      count++;
                      if (err) {
                        logger.error(err);
                      }
                      if (count === data.length) {
                        callback();
                      }
                    }
                  );
                });
              } else {
                count++;
                if (count === data.length) {
                  callback();
                }
              }
            }
          });
        }
      });
    }
  } else {
    callback();
  }
};

var RemoveResourceState = function (
  logKey,
  company,
  tenant,
  resourceid,
  callback
) {
  var StateKey = util.format(
    "ResourceState:%d:%d:%s",
    company,
    tenant,
    resourceid
  );
  redisHandler.RemoveObj(logKey, StateKey, function (err, result) {
    callback(err, result);
  });
};

var SetResourceLogin = function (logKey, basicData, callback) {
  var accessToken = util.format("%d:%d", basicData.Tenant, basicData.Company);
  var preResourceData = {};
  resourceService.GetResourceDetails(
    accessToken,
    basicData.ResourceId,
    function (resErr, resRes, resObj) {
      if (resErr) {
        callback(resErr, resRes, preResourceData);
      } else {
        if (resObj.IsSuccess) {
          var date = new Date();
          preResourceData = {
            Company: resObj.Result.CompanyId,
            Tenant: resObj.Result.TenantId,
            BusinessUnit: basicData.BusinessUnit
              ? basicData.BusinessUnit
              : "default",
            Class: resObj.Result.ResClass,
            Type: resObj.Result.ResType,
            Category: resObj.Result.ResCategory,
            ResourceId: resObj.Result.ResourceId.toString(),
            ResourceName: resObj.Result.ResourceName,
            UserName: basicData.UserName,
            OtherInfo: resObj.Result.OtherData,
            ConcurrencyInfo: [],
            LoginTasks: [],
            ResourceAttributeInfo: [],
          };

          PreProcessResourceData(
            logKey,
            accessToken,
            preResourceData,
            basicData.HandlingTypes,
            function (err, msg, preProcessResData) {
              if (err) {
                callback(err, msg, null);
              } else {
                var concurrencyInfo = [];
                var loginTasks = [];
                var sci = SetConcurrencyInfo(preProcessResData.ConcurrencyInfo);

                sci.on("concurrencyInfo", function (obj) {
                  //Validate login request with handling type
                  var validateHandlingType = commonMethods.FilterByID(
                    basicData.HandlingTypes,
                    "Type",
                    obj.HandlingType
                  );
                  //if(basicData.HandlingTypes.indexOf(obj.HandlingType) > -1 ) {
                  if (validateHandlingType) {
                    //var concurrencySlotInfo = [];
                    for (var i = 0; i < obj.NoOfSlots; i++) {
                      var slotInfokey = util.format(
                        "CSlotInfo:%d:%d:%s:%s:%d",
                        preProcessResData.Company,
                        preProcessResData.Tenant,
                        preProcessResData.ResourceId,
                        obj.HandlingType,
                        i
                      );
                      var slotInfo = {
                        Company: preProcessResData.Company,
                        Tenant: preProcessResData.Tenant,
                        BusinessUnit: preProcessResData.BusinessUnit,
                        HandlingType: obj.HandlingType,
                        State: "Available",
                        StateChangeTime: date.toISOString(),
                        HandlingRequest: "",
                        LastReservedTime: "",
                        MaxReservedTime: 10,
                        MaxAfterWorkTime: 0,
                        MaxFreezeTime: 0,
                        FreezeAfterWorkTime: false,
                        TempMaxRejectCount: 10,
                        ResourceId: preProcessResData.ResourceId,
                        SlotId: i,
                        ObjKey: slotInfokey,
                        OtherInfo: "",
                        EnableToProductivity: obj.EnableToProductivity,
                      };
                      var slotInfoTags = [
                        "company_" + slotInfo.Company,
                        "tenant_" + slotInfo.Tenant,
                        "handlingType_" + slotInfo.HandlingType,
                        "state_" + slotInfo.State,
                        "resourceid_" + preProcessResData.ResourceId,
                        "slotid_" + i,
                        "objtype_CSlotInfo",
                      ];
                      concurrencyInfo.push(slotInfokey);

                      var jsonSlotObj = JSON.stringify(slotInfo);
                      redisHandler.AddObj_V_T(
                        logKey,
                        slotInfokey,
                        jsonSlotObj,
                        slotInfoTags,
                        function (err, reply, vid) {
                          if (err) {
                            logger.error(err);
                          }
                        }
                      );
                    }
                    var cObjkey = util.format(
                      "ConcurrencyInfo:%d:%d:%s:%s",
                      preProcessResData.Company,
                      preProcessResData.Tenant,
                      preProcessResData.ResourceId,
                      obj.HandlingType
                    );

                    var tempRefInfoObj = validateHandlingType.Contact; //JSON.parse(obj.RefInfo);
                    if (tempRefInfoObj) {
                      tempRefInfoObj.ResourceId = preProcessResData.ResourceId;
                      tempRefInfoObj.ResourceName =
                        preProcessResData.ResourceName;
                    }
                    var tempRefInfoObjStr = JSON.stringify(tempRefInfoObj);
                    var concurrencyObj = {
                      Company: preProcessResData.Company,
                      Tenant: preProcessResData.Tenant,
                      BusinessUnit: preProcessResData.BusinessUnit,
                      HandlingType: obj.HandlingType,
                      LastConnectedTime: "",
                      LastRejectedSession: "",
                      RejectCount: 0,
                      MaxRejectCount: 10,
                      IsRejectCountExceeded: false,
                      ResourceId: preProcessResData.ResourceId,
                      UserName: basicData.UserName,
                      ObjKey: cObjkey,
                      RefInfo: tempRefInfoObjStr,
                    };
                    var cObjTags = [
                      "company_" + concurrencyObj.Company,
                      "tenant_" + concurrencyObj.Tenant,
                      "handlingType_" + concurrencyObj.HandlingType,
                      "resourceid_" + preProcessResData.ResourceId,
                      "objtype_ConcurrencyInfo",
                    ];
                    concurrencyInfo.push(cObjkey);
                    loginTasks.push(concurrencyObj.HandlingType);

                    var jsonConObj = JSON.stringify(concurrencyObj);
                    redisHandler.AddObj_V_T(
                      logKey,
                      cObjkey,
                      jsonConObj,
                      cObjTags,
                      function (err, reply, vid) {
                        if (err) {
                          logger.error(err);
                        }
                      }
                    );
                  }
                });

                sci.on("endconcurrencyInfo", function () {
                  var resourceObj = {
                    Company: preProcessResData.Company,
                    Tenant: preProcessResData.Tenant,
                    BusinessUnit: preProcessResData.BusinessUnit,
                    Class: preProcessResData.Class,
                    Type: preProcessResData.Type,
                    Category: preProcessResData.Category,
                    ResourceId: preProcessResData.ResourceId,
                    ResourceName: preProcessResData.ResourceName,
                    UserName: basicData.UserName,
                    ResourceAttributeInfo:
                      preProcessResData.ResourceAttributeInfo,
                    ConcurrencyInfo: concurrencyInfo,
                    LoginTasks: loginTasks,
                    OtherInfo: preProcessResData.OtherInfo,
                  };

                  var key = util.format(
                    "Resource:%d:%d:%s",
                    resourceObj.Company,
                    resourceObj.Tenant,
                    resourceObj.ResourceId
                  );
                  var tag = [
                    "company_" + resourceObj.Company,
                    "tenant_" + resourceObj.Tenant,
                    "class_" + resourceObj.Class,
                    "type_" + resourceObj.Type,
                    "category_" + resourceObj.Category,
                    "resourceid_" + resourceObj.ResourceId,
                    "objtype_Resource",
                  ];

                  var tempAttributeList = [];
                  for (var i in resourceObj.ResourceAttributeInfo) {
                    tempAttributeList.push(
                      resourceObj.ResourceAttributeInfo[i].Attribute
                    );
                  }
                  var sortedAttributes = sortArray.sortData(tempAttributeList);
                  for (var k in sortedAttributes) {
                    tag.push("attribute_" + sortedAttributes[k]);
                  }
                  var jsonObj = JSON.stringify(resourceObj);
                  redisHandler.AddObj_V_T(logKey, key, jsonObj, tag, function (
                    err,
                    reply,
                    vid
                  ) {
                    var resource_issMapKey = util.format(
                      "ResourceIssMap:%d:%d:%s",
                      resourceObj.Company,
                      resourceObj.Tenant,
                      resourceObj.UserName
                    );
                    redisHandler.SetObj_NX(
                      logKey,
                      resource_issMapKey,
                      key,
                      function () {}
                    );
                    resourceStateMapper.SetResourceState(
                      logKey,
                      resourceObj.Company,
                      resourceObj.Tenant,
                      resourceObj.BusinessUnit,
                      resourceObj.ResourceId,
                      resourceObj.UserName,
                      "Available",
                      "Register",
                      function (err, result) {
                        if (
                          resourceObj.ConcurrencyInfo &&
                          resourceObj.ConcurrencyInfo.length === 0
                        ) {
                          resourceStateMapper.SetResourceState(
                            logKey,
                            resourceObj.Company,
                            resourceObj.Tenant,
                            resourceObj.BusinessUnit,
                            resourceObj.ResourceId,
                            resourceObj.UserName,
                            "Available",
                            "Offline",
                            function (err, result) {}
                          );
                        }
                      }
                    );
                    logger.info(
                      "%s Finished AddResource. Result: %s",
                      logKey,
                      reply
                    );
                    callback(err, reply, vid);
                  });
                });
              }
            }
          );
        } else {
          callback(resObj.Exception, resObj.CustomMessage, preResourceData);
        }
      }
    }
  );
};

var AddResource = function (logKey, basicData, callback) {
  logger.info(
    "%s ************************* Start AddResource *************************",
    logKey
  );
  var resourceKey = util.format(
    "Resource:%d:%d:%s",
    basicData.Company,
    basicData.Tenant,
    basicData.ResourceId
  );
  redisHandler.CheckObjExists(logKey, resourceKey, function (err, isExists) {
    if (isExists == "1") {
      RemoveResource(
        logKey,
        basicData.Company.toString(),
        basicData.Tenant.toString(),
        basicData.ResourceId,
        function (err, result) {
          SetResourceLogin(logKey, basicData, function (err, reply, vid) {
            callback(err, reply, vid);
          });
        }
      );
    } else {
      SetResourceLogin(logKey, basicData, function (err, reply, vid) {
        callback(err, reply, vid);
      });
    }
  });
};

var EditResource = function (
  logKey,
  editType,
  accessToken,
  basicData,
  resourceData,
  callback
) {
  var preResourceData = resourceData.Obj;
  var cVid = resourceData.Vid;
  var concurrencyInfo = deepcopy(preResourceData.ConcurrencyInfo);
  var loginTasks = deepcopy(preResourceData.LoginTasks);
  PreProcessResourceData(
    logKey,
    accessToken,
    preResourceData,
    basicData.HandlingTypes,
    function (err, msg, preProcessResData) {
      if (err) {
        callback(err, msg, null);
      } else {
        var date = new Date();
        var sci = SetConcurrencyInfo(preProcessResData.ConcurrencyInfo);

        sci.on("concurrencyInfo", function (obj) {
          //Validate login request with handling type
          var validateHandlingType = commonMethods.FilterByID(
            basicData.HandlingTypes,
            "Type",
            obj.HandlingType
          );
          //if(basicData.HandlingTypes.indexOf(obj.HandlingType) > -1 ) {
          if (validateHandlingType) {
            //var concurrencySlotInfo = [];
            var cObjkey = util.format(
              "ConcurrencyInfo:%d:%d:%s:%s",
              preProcessResData.Company,
              preProcessResData.Tenant,
              preProcessResData.ResourceId,
              obj.HandlingType
            );
            redisHandler.GetObj(logKey, cObjkey, function (cErr, isExists) {
              if (cErr || !isExists) {
                logger.error(cErr);
                isExists = undefined;
              } else {
                isExists = JSON.parse(isExists);
              }

              var tempRefInfoObj = validateHandlingType.Contact; //JSON.parse(obj.RefInfo);
              if (tempRefInfoObj) {
                tempRefInfoObj.ResourceId = preProcessResData.ResourceId;
                tempRefInfoObj.ResourceName = preProcessResData.ResourceName;
              }
              var tempRefInfoObjStr = JSON.stringify(tempRefInfoObj);
              var concurrencyObj = {
                Company: preProcessResData.Company,
                Tenant: preProcessResData.Tenant,
                BusinessUnit: preProcessResData.BusinessUnit,
                HandlingType: obj.HandlingType,
                LastConnectedTime: "",
                LastRejectedSession: "",
                RejectCount: 0,
                MaxRejectCount: 10,
                IsRejectCountExceeded: false,
                ResourceId: preProcessResData.ResourceId,
                UserName: basicData.UserName,
                ObjKey: cObjkey,
                RefInfo: tempRefInfoObjStr,
              };
              var cObjTags = [
                "company_" + basicData.Company,
                "tenant_" + basicData.Tenant,
                "handlingType_" + concurrencyObj.HandlingType,
                "resourceid_" + preProcessResData.ResourceId,
                "objtype_ConcurrencyInfo",
              ];

              var jsonConObj = JSON.stringify(concurrencyObj);
              if (
                loginTasks.indexOf(concurrencyObj.HandlingType) == -1 ||
                !isExists ||
                editType == "addResource"
              ) {
                if (concurrencyInfo.indexOf(cObjkey) === -1) {
                  loginTasks.push(concurrencyObj.HandlingType);
                  concurrencyInfo.push(cObjkey);
                }

                redisHandler.AddObj_V_T(
                  logKey,
                  cObjkey,
                  jsonConObj,
                  cObjTags,
                  function (err, reply, vid) {
                    if (err) {
                      logger.error(err);
                    }
                  }
                );
              } else if (isExists && isExists.IsRejectCountExceeded == true) {
                isExists.IsRejectCountExceeded = false;
                isExists.RejectCount = 0;
                redisHandler.SetObj_T(
                  logKey,
                  cObjkey,
                  JSON.stringify(isExists),
                  cObjTags,
                  function (err, reply) {
                    if (err) {
                      logger.error(err);
                    }
                  }
                );
              } else {
                var tagMetaKey = util.format("tagMeta:%s", cObjkey);
                redisHandler.GetObj(logKey, tagMetaKey, function (err, ceTags) {
                  if (ceTags) {
                    var newCompany = util.format(
                      "company_%s",
                      basicData.Company
                    );
                    commonMethods.AppendNewCompanyTagStr(
                      ceTags,
                      newCompany,
                      function (newTags) {
                        redisHandler.SetTags(
                          logKey,
                          newTags,
                          cObjkey,
                          function (err, reply) {
                            if (err) {
                              logger.error(err);
                            }
                          }
                        );
                      }
                    );
                  }
                });
              }

              for (var i = 0; i < obj.NoOfSlots; i++) {
                var slotInfokey = util.format(
                  "CSlotInfo:%d:%d:%s:%s:%d",
                  preProcessResData.Company,
                  preProcessResData.Tenant,
                  preProcessResData.ResourceId,
                  obj.HandlingType,
                  i
                );
                var slotInfo = {
                  Company: preProcessResData.Company,
                  Tenant: preProcessResData.Tenant,
                  BusinessUnit: preProcessResData.BusinessUnit,
                  HandlingType: obj.HandlingType,
                  State: "Available",
                  StateChangeTime: date.toISOString(),
                  HandlingRequest: "",
                  LastReservedTime: "",
                  MaxReservedTime: 10,
                  MaxAfterWorkTime: 0,
                  MaxFreezeTime: 0,
                  FreezeAfterWorkTime: false,
                  TempMaxRejectCount: 10,
                  ResourceId: preProcessResData.ResourceId,
                  SlotId: i,
                  ObjKey: slotInfokey,
                  OtherInfo: "",
                  EnableToProductivity: obj.EnableToProductivity,
                };
                var slotInfoTags = [
                  "company_" + basicData.Company,
                  "tenant_" + basicData.Tenant,
                  "handlingType_" + slotInfo.HandlingType,
                  "state_" + slotInfo.State,
                  "resourceid_" + preProcessResData.ResourceId,
                  "slotid_" + i,
                  "objtype_CSlotInfo",
                ];

                var jsonSlotObj = JSON.stringify(slotInfo);
                if (!isExists || editType == "addResource") {
                  if (concurrencyInfo.indexOf(slotInfokey) === -1) {
                    concurrencyInfo.push(slotInfokey);
                  }
                  redisHandler.AddObj_V_T(
                    logKey,
                    slotInfokey,
                    jsonSlotObj,
                    slotInfoTags,
                    function (err, reply, vid) {
                      if (err) {
                        logger.error(err);
                      }
                    }
                  );
                } else {
                  var slotTagMetaKey = util.format("tagMeta:%s", slotInfokey);
                  redisHandler.GetObj(logKey, slotTagMetaKey, function (
                    err,
                    seTags
                  ) {
                    if (seTags) {
                      var newCompany = util.format(
                        "company_%s",
                        basicData.Company
                      );
                      commonMethods.AppendNewCompanyTagStr(
                        seTags,
                        newCompany,
                        function (newsTags) {
                          redisHandler.SetTags(
                            logKey,
                            newsTags,
                            slotInfokey,
                            function (err, reply) {
                              if (err) {
                                logger.error(err);
                              }
                            }
                          );
                        }
                      );
                    }
                  });
                }
              }
            });
          }
        });

        sci.on("endconcurrencyInfo", function () {
          var resourceObj = {
            Company: preProcessResData.Company,
            Tenant: preProcessResData.Tenant,
            BusinessUnit: preProcessResData.BusinessUnit,
            Class: preProcessResData.Class,
            Type: preProcessResData.Type,
            Category: preProcessResData.Category,
            ResourceId: preProcessResData.ResourceId,
            ResourceName: preProcessResData.ResourceName,
            UserName: basicData.UserName,
            ResourceAttributeInfo: preProcessResData.ResourceAttributeInfo,
            ConcurrencyInfo: concurrencyInfo,
            LoginTasks: loginTasks,
            OtherInfo: preProcessResData.OtherInfo,
          };

          var key = util.format(
            "Resource:%d:%d:%s",
            resourceObj.Company,
            resourceObj.Tenant,
            resourceObj.ResourceId
          );
          var tag = [
            "company_" + resourceObj.Company,
            "tenant_" + resourceObj.Tenant,
            "class_" + resourceObj.Class,
            "type_" + resourceObj.Type,
            "category_" + resourceObj.Category,
            "resourceid_" + resourceObj.ResourceId,
            "objtype_Resource",
          ];

          var tagMetaKey = util.format("tagMeta:%s", key);
          redisHandler.GetObj(logKey, tagMetaKey, function (err, reTags) {
            if (reTags) {
              var newCompany = util.format("company_%s", basicData.Company);
              commonMethods.AppendNewCompanyTagArray(
                reTags,
                newCompany,
                function (newTags) {
                  tag = newTags;
                  var tempAttributeList = [];
                  for (var i in resourceObj.ResourceAttributeInfo) {
                    tempAttributeList.push(
                      resourceObj.ResourceAttributeInfo[i].Attribute
                    );
                  }
                  var sortedAttributes = sortArray.sortData(tempAttributeList);
                  for (var k in sortedAttributes) {
                    tag.push("attribute_" + sortedAttributes[k]);
                  }
                  var jsonObj = JSON.stringify(resourceObj);

                  redisHandler.SetObj_V_T(
                    logKey,
                    key,
                    jsonObj,
                    tag,
                    cVid.toString(),
                    function (err, reply, vid) {
                      logger.info(
                        "%s Finished SetResource. Result: %s",
                        logKey,
                        reply
                      );
                      if (editType == "addResource") {
                        var statusObj = { State: state, Reason: reason };
                      }
                      ardsMonitoringService.SendResourceStatus(
                        accessToken,
                        resourceObj.ResourceId,
                        undefined
                      );
                      callback(err, reply, vid);
                    }
                  );
                }
              );
            }
          });
        });
      }
    }
  );
};

var ShareResource = function (logKey, basicData, callback) {
  logger.info(
    "%s ************************* Start ShareResource *************************",
    logKey
  );
  var accessToken = util.format("%d:%d", basicData.Tenant, basicData.Company);
  var searchTag = ["resourceid_" + basicData.ResourceId, "objtype_Resource"];

  redisHandler.SearchObj_V_T(logKey, searchTag, function (err, strObj) {
    if (err) {
      logger.error(err);
      callback(err, null, null);
    } else {
      if (strObj.length > 0) {
        EditResource(
          logKey,
          "shareResource",
          accessToken,
          basicData,
          strObj[0],
          function (err, reply, vid) {
            callback(err, reply, vid);
          }
        );
      } else {
        //callback(new Error("Resource Not Found"), null, null);
        SetResourceLogin(logKey, basicData, function (err, reply, vid) {
          callback(err, reply, vid);
        });
      }
    }
  });
};

var RemoveResource = function (logKey, company, tenant, data, callback) {
  logger.info(
    "%s ************************* Start RemoveResource *************************",
    logKey
  );

  var resourceId = (data && typeof data === "object") ? data["resourceid"] : data.resourceid;
  var createdAt = (data && typeof data === "object") ? data["CreatedAt"] : undefined;
  console.log("data",data);
  var key = util.format("Resource:%s:%s:%s", company, tenant, resourceId);
  redisHandler.GetObj(logKey, key, function (err, obj) {
    if (err) {
      callback(err, "false");
    } else {
      var resourceObj = JSON.parse(obj);
      if (resourceObj) {
        RemoveConcurrencyInfo(logKey, resourceObj.ConcurrencyInfo, function () {
          //RemoveResourceState(logKey, resourceObj.Company, resourceObj.Tenant, resourceObj.ResourceId, function () {
          //});

          var tag = [
            "company_" + resourceObj.Company,
            "tenant_" + resourceObj.Tenant,
            "class_" + resourceObj.Class,
            "type_" + resourceObj.Type,
            "category_" + resourceObj.Category,
            "objtype_Resource",
            "resourceid_" + resourceObj.ResourceId,
          ];
          var tagMetaKey = util.format("tagMeta:%s", key);
          redisHandler.GetObj(logKey, tagMetaKey, function (err, reTags) {
            if (reTags) {
              var newCompany = util.format("company_%s", company);
              commonMethods.AppendNewCompanyTagArray(
                reTags,
                newCompany,
                function (newTags) {
                  tag = newTags;
                }
              );
            }
          });

          //var tempAttributeList = [];
          //for (var i in resourceObj.ResourceAttributeInfo) {
          //    tempAttributeList.push(resourceObj.ResourceAttributeInfo[i].Attribute);
          //}
          //var sortedAttributes = sortArray.sortData(tempAttributeList);
          //for (var k in sortedAttributes) {
          //    tag.push("attribute_" + sortedAttributes[k]);
          //}
          resourceStateMapper.SetResourceState(
            logKey,
            resourceObj.Company,
            resourceObj.Tenant,
            resourceObj.BusinessUnit,
            resourceObj.ResourceId,
            resourceObj.UserName,
            "NotAvailable",
            "UnRegister",
            data,
            function (err, result) {
              redisHandler.RemoveObj_V_T(logKey, key, tag, function (
                err,
                result
              ) {
                if (err) {
                  logger.info(
                    "%s Finished RemoveResource. Result: %s",
                    logKey,
                    "false"
                  );
                  callback(err, "false");
                } else {
                  var accessToken = util.format(
                    "%d:%d",
                    resourceObj.Tenant,
                    resourceObj.Company
                  );
                  var pubAdditionalParams = util.format(
                    "resourceName=%s&statusType=%s",
                    resourceObj.ResourceName,
                    "removeResource"
                  );
                  ardsMonitoringService.SendResourceStatus(
                    accessToken,
                    resourceObj.ResourceId,
                    pubAdditionalParams
                  );
                  logger.info(
                    "%s Finished RemoveResource. Result: %s",
                    logKey,
                    result
                  );
                  callback(null, result);
                }
              });
            }
          );
        });
      } else {
        callback(null, "true");
      }
    }
  });
};

var RemoveShareResource = function (
  logKey,
  company,
  tenant,
  resourceId,
  handlingType,
  callback
) {
  logger.info(
    "%s ************************* Start RemoveShareResource *************************",
    logKey
  );
  var accessToken = util.format("%s:%s", tenant, company);
  var searchTag = ["resourceid_" + resourceId, "objtype_Resource"];

  redisHandler.SearchObj_V_T(logKey, searchTag, function (err, strObj) {
    if (err) {
      logger.error(err);
      callback(err, null, null);
    } else {
      if (strObj && Array.isArray(strObj) && strObj.length > 0) {
        var preResourceData = strObj[0].Obj;
        var cVid = strObj[0].Vid;
        var concurrencyInfo = deepcopy(preResourceData.ConcurrencyInfo);
        var loginTasks = deepcopy(preResourceData.LoginTasks);
        var htArray = [{ Type: handlingType }];
        PreProcessResourceData(
          logKey,
          accessToken,
          preResourceData,
          htArray,
          function (err, msg, preProcessResData, attributeToRemove) {
            if (err) {
              callback(err, msg, null);
            } else {
              var sci = SetConcurrencyInfo(preProcessResData.ConcurrencyInfo);

              sci.on("concurrencyInfo", function (obj) {
                //Validate login request with handling type
                if (obj.HandlingType == handlingType) {
                  //var concurrencySlotInfo = [];
                  var cObjkey = util.format(
                    "ConcurrencyInfo:%d:%d:%s:%s",
                    preProcessResData.Company,
                    preProcessResData.Tenant,
                    preProcessResData.ResourceId,
                    obj.HandlingType
                  );
                  redisHandler.CheckObjExists(logKey, cObjkey, function (
                    cErr,
                    isExists
                  ) {
                    if (cErr) {
                      logger.error(cErr);
                      isExists = 0;
                    }
                    if (isExists == 1) {
                      var tagMetaKey = util.format("tagMeta:%s", cObjkey);
                      redisHandler.GetObj(logKey, tagMetaKey, function (
                        err,
                        ceTags
                      ) {
                        if (ceTags) {
                          var newCompany = util.format("company_%s", company);
                          commonMethods.RemoveTagFromTagStr(
                            ceTags,
                            newCompany,
                            function (newTags) {
                              if (newTags.includes("company_")) {
                                redisHandler.SetTags(
                                  logKey,
                                  newTags,
                                  cObjkey,
                                  function (err, reply) {
                                    if (err) {
                                      logger.error(err);
                                    }
                                  }
                                );
                              } else {
                                commonMethods.ConvertTagStrToArray(
                                  newTags,
                                  function (slotInfoTags) {
                                    redisHandler.RemoveObj_V_T(
                                      logKey,
                                      cObjkey,
                                      slotInfoTags,
                                      function (err, result) {
                                        if (err) {
                                          logger.error(err);
                                        } else {
                                          logger.info(
                                            "Remove Concurrency Obj:: " + result
                                          );
                                        }
                                      }
                                    );
                                  }
                                );
                              }
                            }
                          );
                        }
                      });
                    }

                    function setSlotDetail(slotInfokey, setSlotDetailCallback) {
                      //var slotInfokey = util.format('CSlotInfo:%d:%d:%s:%s:%d', preProcessResData.Company, preProcessResData.Tenant, preProcessResData.ResourceId, obj.HandlingType, i);

                      if (isExists == 1) {
                        var slotTagMetaKey = util.format(
                          "tagMeta:%s",
                          slotInfokey
                        );
                        redisHandler.GetObj(logKey, slotTagMetaKey, function (
                          err,
                          seTags
                        ) {
                          if (seTags) {
                            var newCompany = util.format("company_%s", company);
                            commonMethods.RemoveTagFromTagStr(
                              seTags,
                              newCompany,
                              function (newsTags) {
                                if (newsTags.includes("company_")) {
                                  redisHandler.SetTags(
                                    logKey,
                                    newsTags,
                                    slotInfokey,
                                    function (err, reply) {
                                      if (err) {
                                        logger.error(err);
                                      }
                                    }
                                  );
                                } else {
                                  commonMethods.ConvertTagStrToArray(
                                    newsTags,
                                    function (slotInfoTags) {
                                      redisHandler.RemoveObj_V_T(
                                        logKey,
                                        slotInfokey,
                                        slotInfoTags,
                                        function (err, result) {
                                          if (err) {
                                            logger.error(err);
                                          } else {
                                            logger.info(
                                              "Remove ConcurrencySlot Obj:: " +
                                                result
                                            );
                                          }
                                        }
                                      );
                                    }
                                  );
                                }
                              }
                            );
                          }
                        });
                      }

                      setSlotDetailCallback();
                    }

                    var setSlotDetails = [];
                    for (var i = 0; i < obj.NoOfSlots; i++) {
                      var slotInfokey = util.format(
                        "CSlotInfo:%d:%d:%s:%s:%d",
                        preProcessResData.Company,
                        preProcessResData.Tenant,
                        preProcessResData.ResourceId,
                        obj.HandlingType,
                        i
                      );
                      setSlotDetails.push(
                        setSlotDetail.bind(this, slotInfokey)
                      );
                    }

                    async.parallel(setSlotDetails, function () {
                      logger.info("setSlotDetails Success");
                    });
                  });
                }
              });

              sci.on("endconcurrencyInfo", function () {
                var resourceObj = {
                  Company: preProcessResData.Company,
                  Tenant: preProcessResData.Tenant,
                  BusinessUnit: preProcessResData.BusinessUnit,
                  Class: preProcessResData.Class,
                  Type: preProcessResData.Type,
                  Category: preProcessResData.Category,
                  ResourceId: preProcessResData.ResourceId,
                  ResourceName: preProcessResData.ResourceName,
                  UserName: preProcessResData.UserName,
                  ResourceAttributeInfo:
                    preProcessResData.ResourceAttributeInfo,
                  ConcurrencyInfo: concurrencyInfo,
                  LoginTasks: loginTasks,
                  OtherInfo: preProcessResData.OtherInfo,
                };

                var key = util.format(
                  "Resource:%d:%d:%s",
                  resourceObj.Company,
                  resourceObj.Tenant,
                  resourceObj.ResourceId
                );

                var tagMetaKey = util.format("tagMeta:%s", key);
                redisHandler.GetObj(logKey, tagMetaKey, function (err, reTags) {
                  if (reTags) {
                    var tagsToRemove = [];
                    if (resourceObj.Company !== company) {
                      tagsToRemove = [util.format("company_%s", company)];
                    }

                    var handlingTypesToRemove = [];
                    if (attributeToRemove && attributeToRemove.length > 0) {
                      for (var i in attributeToRemove) {
                        if (
                          handlingTypesToRemove.indexOf(
                            attributeToRemove[i].HandlingType
                          ) === -1
                        ) {
                          handlingTypesToRemove.push(
                            attributeToRemove[i].HandlingType
                          );
                        }
                        tagsToRemove.push(
                          "attribute_" + attributeToRemove[i].Attribute
                        );
                        resourceObj.ResourceAttributeInfo = commonMethods.RemoveItemFromObjectArray(
                          resourceObj.ResourceAttributeInfo,
                          "Attribute",
                          attributeToRemove[i].Attribute
                        );
                      }
                    } else {
                      handlingTypesToRemove.push(handlingType);
                    }

                    var cInfoCopy = deepcopy(concurrencyInfo);
                    var tInfoCopy = deepcopy(loginTasks);

                    for (var k in handlingTypesToRemove) {
                      for (var j in cInfoCopy) {
                        var cIndex = cInfoCopy[j].indexOf(
                          handlingTypesToRemove[k]
                        );
                        if (cIndex > -1) {
                          var removeIndex = resourceObj.ConcurrencyInfo.indexOf(
                            cInfoCopy[j]
                          );
                          if (removeIndex > -1) {
                            resourceObj.ConcurrencyInfo.splice(removeIndex, 1);
                          }
                        }
                      }
                      //for(var l in tInfoCopy) {
                      var tIndex = tInfoCopy.indexOf(handlingTypesToRemove[k]);
                      if (tIndex > -1) {
                        resourceObj.LoginTasks.splice(tIndex, 1);
                      }
                      //}
                    }

                    if (
                      resourceObj.LoginTasks &&
                      resourceObj.LoginTasks.length === 0
                    )  {
                      var resourceStateKey = util.format(
                        "ResourceState:%d:%d:%s",
                        resourceObj.Company,
                        resourceObj.Tenant,
                        resourceObj.ResourceId
                      );
                      logger.info("resourceStateKey",resourceStateKey);
                      redisHandler.GetObj(logKey, resourceStateKey, function (
                        stateErr,
                        stateStr
                      ) {
                        var currentState = null;
                        if (!stateErr && stateStr) {
                          try {
                            currentState = JSON.parse(stateStr);
                          } catch (e) {}
                        }
                        var onBreak =
                          currentState &&
                          currentState.State === "NotAvailable" &&
                          currentState.Reason &&
                          currentState.Reason.toLowerCase().indexOf("break") > -1;
                        logger.log("onBreak",onBreak);
                        if (onBreak) {
                          logger.info(
                            "%s Resource is on break, skipping forced Available on last task removal",
                            logKey
                          );
                        } else {
                          resourceStateMapper.SetResourceState(
                            logKey,
                            resourceObj.Company,
                            resourceObj.Tenant,
                            resourceObj.BusinessUnit,
                            resourceObj.ResourceId,
                            resourceObj.UserName,
                            "Available",
                            "Offline",
                            function (err, result) {}
                          );
                        }
                      });
                    } else {
                      var pubAdditionalParams = util.format(
                        "resourceName=%s&statusType=%s&task=%s",
                        resourceObj.ResourceName,
                        "removeTask",
                        handlingType
                      );
                      ardsMonitoringService.SendResourceStatus(
                        accessToken,
                        resourceObj.ResourceId,
                        pubAdditionalParams
                      );
                    }

                    commonMethods.RemoveTagsFromTagArray(
                      reTags,
                      tagsToRemove,
                      function (newTags) {
                        var jsonObj = JSON.stringify(resourceObj);

                        redisHandler.SetObj_V_T(
                          logKey,
                          key,
                          jsonObj,
                          newTags,
                          cVid.toString(),
                          function (err, reply, vid) {
                            logger.info(
                              "%s Finished SetResource. Result: %s",
                              logKey,
                              reply
                            );
                            callback(err, reply, vid);
                          }
                        );
                      }
                    );
                  }
                });
              });
            }
          }
        );
      } else {
        callback(new Error("No logged in Resource Found."), null, null);
      }
    }
  });
};

var SetResource = function (logKey, company, tenant, basicObj, callback) {
  logger.info(
    "%s ************************* Start SetResource *************************",
    logKey
  );

  var key = util.format(
    "Resource:%d:%d:%s",
    company,
    tenant,
    basicObj.ResourceId
  );

  redisHandler.GetObj_V(logKey, key, function (err, jobj, cVid) {
    if (err) {
      logger.error(err);
      callback(err, undefined, undefined);
    } else {
      if (jobj) {
        var obj = JSON.parse(jobj);
        var resourceObj = {
          Company: obj.Company,
          Tenant: obj.Tenant,
          BusinessUnit: obj.BusinessUnit,
          Class: obj.Class,
          Type: obj.Type,
          Category: obj.Category,
          ResourceId: obj.ResourceId,
          ResourceName: obj.ResourceName,
          UserName: obj.UserName,
          ResourceAttributeInfo: obj.ResourceAttributeInfo,
          ConcurrencyInfo: obj.ConcurrencyInfo,
          LoginTasks: obj.LoginTasks,
          OtherInfo: basicObj.OtherInfo ? basicObj.OtherInfo : obj.OtherInfo,
        };

        var checkExist = undefined;
        resourceObj.ResourceAttributeInfo.forEach(function (
          resAttInfo,
          resAttIndex
        ) {
          if (
            resAttInfo.Attribute === basicObj.ResourceAttributeInfo.Attribute
          ) {
            checkExist = resAttIndex;
          }
        });

        //var checkExist = resourceObj.ResourceAttributeInfo.indexOf(basicObj.ResourceAttributeInfo);
        if (checkExist > -1) {
          resourceObj.ResourceAttributeInfo[checkExist] =
            basicObj.ResourceAttributeInfo;
        } else {
          //resourceObj.ResourceAttributeInfo[checkExist] = basicObj.ResourceAttributeInfo;

          resourceObj.ResourceAttributeInfo.push(
            basicObj.ResourceAttributeInfo
          );
        }

        var defaultTags = [
          "company_" + resourceObj.Company,
          "tenant_" + resourceObj.Tenant,
          "class_" + resourceObj.Class,
          "type_" + resourceObj.Type,
          "category_" + resourceObj.Category,
          "resourceid_" + resourceObj.ResourceId,
          "objtype_Resource",
        ];

        var tagMetaKey = util.format("tagMeta:%s", key);
        redisHandler.GetObj(logKey, tagMetaKey, function (err, reTags) {
          if (reTags) {
            var tagIndexToRemove = [];
            var existingTags = reTags.split(":");

            existingTags.splice(0, 1);

            defaultTags = existingTags.filter(function (eTag) {
              if (eTag.indexOf("attribute_") === -1) {
                return eTag;
              }
            });
          }

          var tempAttributeList = [];
          resourceObj.ResourceAttributeInfo.forEach(function (resAttrInfo) {
            tempAttributeList.push(resAttrInfo.Attribute);
          });

          var sortedAttributes = sortArray.sortData(tempAttributeList);

          sortedAttributes.forEach(function (sortedAttr) {
            defaultTags.push("attribute_" + sortedAttr);
          });

          var jsonObj = JSON.stringify(resourceObj);

          redisHandler.SetObj_V_T(
            logKey,
            key,
            jsonObj,
            defaultTags,
            cVid,
            function (err, reply, vid) {
              logger.info("%s Finished SetResource. Result: %s", logKey, reply);
              callback(err, reply, vid);
            }
          );
        });
      } else {
        callback(
          new Error("No registerd resource found"),
          undefined,
          undefined
        );
      }
    }
  });
};

var GetResource = function (logKey, company, tenant, resourceId, callback) {
  logger.info(
    "%s ************************* Start GetResource *************************",
    logKey
  );

  var key = util.format("Resource:%s:%s:%s", company, tenant, resourceId);
  redisHandler.GetObj_V(logKey, key, function (err, result, vid) {
    logger.info("%s Finished GetResource. Result: %s", logKey, result);
    if (err) {
      callback(err, undefined, 0);
    } else {
      if (result) {
        var resourceObj = JSON.parse(result);

        if (
          resourceObj.ConcurrencyInfo &&
          resourceObj.ConcurrencyInfo.length > 0
        ) {
          redisHandler.MGetObj(logKey, resourceObj.ConcurrencyInfo, function (
            err,
            cObjs
          ) {
            if (cObjs && cObjs.length > 0) {
              var tempConcurrencyInfo = [];
              var tempSlotInfo = [];
              for (var i = 0; i < cObjs.length; i++) {
                var cObj = JSON.parse(cObjs[i]);

                if (cObj.ObjKey.indexOf("CSlotInfo") > -1) {
                  tempSlotInfo.push(cObj);
                } else {
                  cObj.SlotInfo = [];
                  tempConcurrencyInfo.push(cObj);
                }
              }

              for (var j = 0; j < tempConcurrencyInfo.length; j++) {
                var tci = tempConcurrencyInfo[j];

                for (var k = 0; k < tempSlotInfo.length; k++) {
                  var rsi = tempSlotInfo[k];
                  if (rsi.HandlingType === tci.HandlingType) {
                    tci.SlotInfo.push(rsi);
                  }
                }
              }

              resourceObj.ConcurrencyInfo = tempConcurrencyInfo;
            }

            callback(err, resourceObj, vid);
          });
        } else {
          callback(err, resourceObj, vid);
        }
      } else {
        callback(undefined, undefined, vid);
      }
    }
  });
};

var GetResourceState = function (
  logKey,
  company,
  tenant,
  resourceId,
  callback
) {
  logger.info(
    "%s ************************* Start GetResourceState *************************",
    logKey
  );

  var key = util.format("ResourceState:%s:%s:%s", company, tenant, resourceId);
  redisHandler.GetObj(logKey, key, function (err, result) {
    logger.info("%s Finished GetResourceState. Result: %s", logKey, result);
    if (result) {
      callback(err, JSON.parse(result));
    } else {
      callback(new Error("No Resource State Found"), null);
    }
  });
};

var GetMyChats = function (
  company,
  tenant,
  resourceId,
  callback
) {
  logger.info(
    "%s ************************* Start Get My Whatsapp Chats *************************"
  );

  var key = util.format("socialChats:%s:%s:%s",tenant, company, resourceId);
  redisHandler.GetHObj(key, function (err, result) {
    logger.info("%s Finished Get My Whatsapp Chats. Result: %s", result);
     if (result) {
      let data = result;
          const parsed = {};
          for (const [key, value] of Object.entries(data)) {
            try {
              // Check if value is a string
              if (typeof value === 'string') {
                parsed[key] = JSON.parse(value); // Just parse once
              } else {
                parsed[key] = value; // Already an object
              }
            } catch (e) {
              console.error(`Failed to parse key ${key}:`, e.message);
            }
          }
          console.log(parsed);
      callback(err, parsed);
    } else {
      callback(new Error("No Chats Found"), null);
    }
  });
};

var SearchResourcebyTags = function (logKey, tags, callback) {
  logger.info(
    "%s ************************* Start SearchResourcebyTags *************************",
    logKey
  );

  if (Array.isArray(tags)) {
    tags.push("objtype_Resource");
    redisHandler.SearchObj_V_T(logKey, tags, function (err, result) {
      logger.info(
        "%s Finished SearchResourcebyTags. Result: %s",
        logKey,
        result
      );
      callback(err, result);
    });
  } else {
    var e = new Error();
    e.message = "tags must be a string array";
    logger.info(
      "%s Finished SearchResourcebyTags. Result: %s",
      logKey,
      "tags must be a string array"
    );
    callback(e, null);
  }
};

var UpdateLastConnectedTime = function (
  logKey,
  company,
  tenant,
  handlingType,
  resourceid,
  event,
  maxRejectCount,
  callback
) {
  logger.info(
    "%s ************************* Start UpdateLastConnectedTime *************************",
    logKey
  );

  var cObjkey = util.format(
    "ConcurrencyInfo:%d:%d:%s:%s",
    company,
    tenant,
    resourceid,
    handlingType
  );
  var date = new Date();

  redisHandler.GetObj_V(logKey, cObjkey, function (err, obj, vid) {
    if (err) {
      logger.error(err);
    } else {
      var tagMetaKey = util.format("tagMeta:%s", cObjkey);
      redisHandler.GetObj(logKey, tagMetaKey, function (err, ceTags) {
        if (err) {
          callback(err, null, null);
        }
        if (ceTags) {
          commonMethods.GetSortedCompanyTagArray(ceTags, function (
            companyTags
          ) {
            var cObj = JSON.parse(obj);
            if (event == "reserved") {
              if (maxRejectCount) cObj.MaxRejectCount = maxRejectCount;
              cObj.LastConnectedTime = date.toISOString();
            } else if (event == "connected") {
              cObj.RejectCount = 0;
              cObj.IsRejectCountExceeded = false;
            } else {
              callback(new Error("Invalied event"), null, null);
            }
            var jCObj = JSON.stringify(cObj);
            var tags = [
              "tenant_" + cObj.Tenant,
              "handlingType_" + cObj.HandlingType,
              "resourceid_" + cObj.ResourceId,
              "objtype_ConcurrencyInfo",
            ];
            var cObjTags = companyTags.concat(tags);
            redisHandler.SetObj_V_T(
              logKey,
              cObjkey,
              jCObj,
              cObjTags,
              vid,
              function () {
                logger.info(
                  "%s Finished UpdateLastConnectedTime. Result: %s",
                  logKey,
                  result
                );
                callback(err, result, vid);
              }
            );
          });
        } else {
          callback(new Error("Update Redis tags failed"), null, null);
        }
      });
    }
  });
};

var UpdateRejectCount = function (
  logKey,
  company,
  tenant,
  handlingType,
  resourceid,
  rejectedSession,
  reason,
  callback
) {
  logger.info(
    "%s ************************* Start UpdateRejectCount *************************",
    logKey
  );

  var cObjkey = util.format(
    "ConcurrencyInfo:%d:%d:%s:%s",
    company,
    tenant,
    resourceid,
    handlingType
  );
  var date = new Date();

  redisHandler.GetObj_V(logKey, cObjkey, function (err, obj, vid) {
    if (err) {
      logger.error(err);
      callback(err, null, null);
    } else {
      var tagMetaKey = util.format("tagMeta:%s", cObjkey);
      redisHandler.GetObj(logKey, tagMetaKey, function (err, ceTags) {
        if (err) {
          callback(err, null, null);
        }
        if (ceTags) {
          commonMethods.GetSortedCompanyTagArray(ceTags, function (
            companyTags
          ) {
            var cObj = JSON.parse(obj);
            cObj.RejectCount = cObj.RejectCount + 1;
            cObj.LastRejectedSession = rejectedSession;
            if (cObj.RejectCount >= cObj.MaxRejectCount) {
              logger.info("Reject Count Exceeded:: " + cObj.UserName);
              cObj.IsRejectCountExceeded = true;

              var notificationMsg = {
                From: "ARDS",
                Direction: "STATELESS",
                To: cObj.UserName,
                Message:
                  "Reject Count Exceeded!, Account Suspended for Task: " +
                  cObj.HandlingType,
              };
              notificationService.SendNotificationInitiate(
                logKey,
                "message",
                "",
                notificationMsg,
                company,
                tenant
              );
              notificationService.SendNotificationInitiate(
                logKey,
                "agent_suspended",
                "",
                notificationMsg,
                company,
                tenant
              );
            }
            var jCObj = JSON.stringify(cObj);
            var tags = [
              "tenant_" + cObj.Tenant,
              "handlingType_" + cObj.HandlingType,
              "resourceid_" + cObj.ResourceId,
              "objtype_ConcurrencyInfo",
            ];
            var cObjTags = companyTags.concat(tags);

            redisHandler.SetObj_V_T(
              logKey,
              cObjkey,
              jCObj,
              cObjTags,
              vid,
              function () {
                logger.info(
                  "%s Finished UpdateRejectCount. Result: %s",
                  logKey,
                  result
                );
                callback(err, result, vid);
              }
            );

            var internalToken = util.format("%d:%d", tenant, company);
            resourceService.AddResourceTaskRejectInfo(
              internalToken,
              cObj.BusinessUnit,
              cObj.ResourceId,
              cObj.HandlingType,
              reason,
              "",
              rejectedSession,
              function () {}
            );
          });
        } else {
          callback(new Error("Update Redis tags failed"), null, null);
        }
      });
    }
  });
};

var UpdateSlotStateAvailable = function (
  logKey,
  company,
  tenant,
  handlingType,
  resourceid,
  slotid,
  reason,
  otherInfo,
  callingParty,
  callback
) {
  logger.info(
    "%s ************************* Start UpdateSlotStateAvailable *************************",
    logKey
  );

  var slotInfokey = util.format(
    "CSlotInfo:%s:%s:%s:%s:%s",
    company,
    tenant,
    resourceid,
    handlingType,
    slotid
  );
  var redLokKey = util.format("lockM:%s", slotInfokey);

  redisHandler.RLock.lock(redLokKey, 500).then(function (lock) {
    redisHandler.GetObj_V(logKey, slotInfokey, function (err, obj, vid) {
      if (err) {
        logger.error(err);
        lock.unlock().catch(function (err) {
          logger.error(err);
        });
        callback(err, false);
      } else {
        var tempObj = JSON.parse(obj);
        var tempObjCopy = deepcopy(tempObj);
        var isAcwEndRequest = CanEndManualAcw(callingParty);
        logger.info(
          "=========================================================================================="
        );
        logger.info("callingParty:: " + callingParty);
        logger.info("tempObj.State:: " + tempObj.State);

        if (
          callingParty === "Completed" &&
          tempObj.State === "AfterWork" &&
          tempObj.FreezeAfterWorkTime === true
        ) {
          logger.info("Reject Available Request:: Completed");
          lock.unlock().catch(function (err) {
            logger.error(err);
          });
          callback(new Error("Resource in AfterWork Freeze State"), null);
        } else if (
          callingParty === "Completed" &&
          tempObj.State === "Reserved"
        ) {
          logger.info("Reject Available Request:: Reserved");
          lock.unlock().catch(function (err) {
            logger.error(err);
          });
          callback(new Error("Resource in Reserved State"), null);
        } else if (
          callingParty === "Completed" &&
          tempObj.State === "Connected"
        ) {
          logger.info("Reject Available Request:: Connected");
          lock.unlock().catch(function (err) {
            logger.error(err);
          });
          callback(new Error("Resource in Connected State"), null);
        } else if (
          callingParty === "endFreeze" &&
          tempObj.State != "AfterWork"
        ) {
          logger.info("Reject Available Request:: endFreeze");
          lock.unlock().catch(function (err) {
            logger.error(err);
          });
          callback(new Error("Resource in Connected State"), null);
        } else if (isAcwEndRequest && tempObj.State === "Available") {
          // Duplicate / late ACW-end (e.g. client retry after a network
          // error, or the fallback already ran): nothing to do, report OK.
          logger.info("%s %s:: Slot already Available", logKey, callingParty);
          lock.unlock().catch(function (err) {
            logger.error(err);
          });
          callback(null, "Slot Already in Available State");
        } else if (isAcwEndRequest && tempObj.State !== "AfterWork") {
          // A late ACW-end must never free a slot that is now handling a
          // new request (Reserved / Connected).
          logger.info(
            "%s Reject Available Request:: %s - slot in %s, not in AfterWork",
            logKey,
            callingParty,
            tempObj.State
          );
          lock.unlock().catch(function (err) {
            logger.error(err);
          });
          callback(new Error("Slot not in AfterWork State"), null);
        } else if (
          tempObj.State === "AfterWork" &&
          IsManualAcwEndOnly(tempObj.HandlingType) &&
          !isAcwEndRequest
        ) {
          if (callingParty === "endFreeze") {
            // End the freeze only; the agent must still end ACW manually.
            logger.info(
              "endFreeze:: CALL slot stays in AfterWork until agent ends ACW"
            );
            EndSlotFreezeKeepAfterWork(
              logKey,
              company,
              tenant,
              resourceid,
              slotInfokey,
              tempObj,
              vid,
              lock,
              callback
            );
          } else {
            logger.info(
              "Reject Available Request:: %s - CALL slot in AfterWork, waiting for agent to end ACW",
              callingParty
            );
            lock.unlock().catch(function (err) {
              logger.error(err);
            });
            callback(
              new Error(
                "Resource in AfterWork State, ACW must be ended by the agent"
              ),
              null
            );
          }
        } else {
          if (tempObj.State !== "Available") {
            logger.info("Set Available");
            var tagMetaKey = util.format("tagMeta:%s", slotInfokey);
            redisHandler.GetObj(logKey, tagMetaKey, function (err, ceTags) {
              if (err) {
                lock.unlock().catch(function (err) {
                  logger.error(err);
                });
                callback(err, null, null);
              }
              if (ceTags) {
                commonMethods.GetSortedCompanyTagArray(ceTags, function (
                  companyTags
                ) {
                  var date = new Date();
                  var handledRequest = tempObj.HandlingRequest;

                  if (tempObj.FreezeAfterWorkTime) {
                    try {
                      scheduleWorkerHandler.endFreeze(
                        company,
                        tenant,
                        resourceid,
                        logKey
                      );
                    } catch (ex) {
                      logger.error(
                        "scheduleWorkerHandler.endFreeze Error :: " + ex
                      );
                    }
                  }
                  tempObj.State = "Available";
                  tempObj.StateChangeTime = date.toISOString();
                  tempObj.HandlingRequest = "";
                  tempObj.FreezeAfterWorkTime = false;
                  tempObj.OtherInfo = "";
                  var tags = [
                    "tenant_" + tempObj.Tenant,
                    "handlingType_" + tempObj.HandlingType,
                    "state_" + tempObj.State,
                    "resourceid_" + tempObj.ResourceId,
                    "slotid_" + tempObj.SlotId,
                    "objtype_CSlotInfo",
                  ];
                  var slotInfoTags = companyTags.concat(tags);
                  var jsonObj = JSON.stringify(tempObj);
                  redisHandler.SetObj_V_T(
                    logKey,
                    slotInfokey,
                    jsonObj,
                    slotInfoTags,
                    vid,
                    function (err, reply, vid) {
                      logger.info(
                        "%s Finished UpdateSlotStateAvailable. Result: %s",
                        logKey,
                        reply
                      );
                      if (err != null) {
                        logger.error(err);
                      } else {
                        var duration = moment(tempObj.StateChangeTime).diff(
                          moment(tempObjCopy.StateChangeTime),
                          "seconds"
                        );
                        var internalAccessToken = util.format(
                          "%s:%s",
                          tenant,
                          company
                        );
                        console.log(
                          "ResourceId : " +
                            tempObj.ResourceId +
                            " , State : " +
                            tempObj.State +
                            " , otherInfo : " +
                            otherInfo
                        );
                        resourceService.AddResourceStatusChangeInfo(
                          internalAccessToken,
                          tempObj.BusinessUnit,
                          tempObj.ResourceId,
                          "SloatStatus",
                          tempObj.State,
                          otherInfo,
                          {
                            SessionId: handledRequest,
                            Direction: "",
                          },
                          function (err, result, obj) {
                            if (err) {
                              logger.error(
                                "AddResourceStatusChangeInfo Failed.",
                                err
                              );
                            } else {
                              logger.info(
                                "AddResourceStatusChangeInfo Success.",
                                obj
                              );
                              resourceService.AddResourceStatusDurationInfo(
                                internalAccessToken,
                                tempObj.BusinessUnit,
                                tempObj.ResourceId,
                                "SloatStatus",
                                tempObjCopy.State,
                                "",
                                tempObjCopy.OtherInfo,
                                tempObjCopy.HandlingRequest,
                                duration,
                                function () {
                                  if (err) {
                                    logger.error(
                                      "AddResourceStatusDurationInfo Failed.",
                                      err
                                    );
                                  } else {
                                    logger.info(
                                      "AddResourceStatusDurationInfo Success.",
                                      obj
                                    );
                                  }
                                }
                              );
                            }
                          }
                        );
                      }
                      lock.unlock().catch(function (err) {
                        logger.error(err);
                      });
                      callback(err, reply);
                    }
                  );
                });
              } else {
                lock.unlock().catch(function (err) {
                  logger.error(err);
                });
                callback(new Error("Update Redis tags failed"), null, null);
              }
            });
          } else {
            lock.unlock().catch(function (err) {
              logger.error(err);
            });
            callback(new Error("Slot Already in Available State"), null, null);
          }
        }
      }
    });
  }, function (lockErr) {
    // Lock could not be taken: report it so callers (e.g. the ACW
    // fallback) can retry instead of waiting forever.
    logger.error("%s UpdateSlotStateAvailable lock failed :: %s", logKey, lockErr);
    callback(lockErr || new Error("Slot lock failed"), null);
  });
};

var UpdateSlotStateAfterWork = function (
  logKey,
  company,
  tenant,
  handlingType,
  resourceid,
  slotid,
  sessionid,
  reason,
  otherInfo,
  direction,
  callback
) {
  logger.info(
    "%s ************************* Start UpdateSlotStateAfterWork *************************",
    logKey
  );

  var slotInfokey = util.format(
    "CSlotInfo:%s:%s:%s:%s:%s",
    company,
    tenant,
    resourceid,
    handlingType,
    slotid
  );
  var redLokKey = util.format("lockM:%s", slotInfokey);

  redisHandler.RLock.lock(redLokKey, 500).then(function (lock) {
    redisHandler.GetObj_V(logKey, slotInfokey, function (err, obj, vid) {
      if (err) {
        logger.error(err);
        lock.unlock().catch(function (err) {
          logger.error(err);
        });
        callback(err, false);
      } else {
        var tagMetaKey = util.format("tagMeta:%s", slotInfokey);
        redisHandler.GetObj(logKey, tagMetaKey, function (err, ceTags) {
          if (err) {
            lock.unlock().catch(function (err) {
              logger.error(err);
            });
            callback(err, null);
          }
          if (ceTags) {
            commonMethods.GetSortedCompanyTagArray(ceTags, function (
              companyTags
            ) {
              var date = new Date();
              var tempObj = JSON.parse(obj);
              var tempObjCopy = deepcopy(tempObj);
              if (
                tempObj.State === "Connected" ||
                tempObj.State === "Reserved"
              ) {
                var handledRequest = tempObj.HandlingRequest;

                tempObj.State = "AfterWork";
                tempObj.StateChangeTime = date.toISOString();
                tempObj.OtherInfo = "";
                var tags = [
                  "tenant_" + tempObj.Tenant,
                  "handlingType_" + tempObj.HandlingType,
                  "state_" + tempObj.State,
                  "resourceid_" + tempObj.ResourceId,
                  "slotid_" + tempObj.SlotId,
                  "handlingrequest_" + tempObj.HandlingRequest,
                  "objtype_CSlotInfo",
                ];
                var slotInfoTags = companyTags.concat(tags);
                var jsonObj = JSON.stringify(tempObj);
                redisHandler.SetObj_V_T(
                  logKey,
                  slotInfokey,
                  jsonObj,
                  slotInfoTags,
                  vid,
                  function (err, reply, vid) {
                    logger.info(
                      "%s Finished UpdateSlotStateAfterWork. Result: %s",
                      logKey,
                      reply
                    );
                    if (err != null) {
                      lock.unlock().catch(function (err) {
                        logger.error(err);
                      });
                      logger.error(err);
                    } else {
                      var duration = moment(tempObj.StateChangeTime).diff(
                        moment(tempObjCopy.StateChangeTime),
                        "seconds"
                      );
                      SetProductivityData(
                        logKey,
                        company,
                        tenant,
                        tempObj.BusinessUnit,
                        resourceid,
                        "Completed"
                      );
                      var internalAccessToken = util.format(
                        "%s:%s",
                        tenant,
                        company
                      );
                      resourceService.AddResourceStatusChangeInfo(
                        internalAccessToken,
                        tempObj.BusinessUnit,
                        resourceid,
                        "SloatStatus",
                        "Completed",
                        handlingType,
                        {
                          SessionId: sessionid,
                          Direction: handlingType + direction,
                        },
                        function (err, result, obj) {
                          if (err) {
                            logger.error(
                              "AddResourceStatusChangeInfo Failed.",
                              err
                            );
                          } else {
                            logger.info(
                              "AddResourceStatusChangeInfo Success.",
                              obj
                            );
                            resourceService.AddResourceStatusDurationInfo(
                              internalAccessToken,
                              tempObj.BusinessUnit,
                              tempObj.ResourceId,
                              "SloatStatus",
                              tempObjCopy.State,
                              "",
                              tempObjCopy.OtherInfo,
                              tempObjCopy.HandlingRequest,
                              duration,
                              function () {
                                if (err) {
                                  logger.error(
                                    "AddResourceStatusDurationInfo Failed.",
                                    err
                                  );
                                } else {
                                  logger.info(
                                    "AddResourceStatusDurationInfo Success.",
                                    obj
                                  );
                                }
                              }
                            );
                          }

                          resourceService.AddResourceStatusChangeInfo(
                            internalAccessToken,
                            tempObj.BusinessUnit,
                            resourceid,
                            "SloatStatus",
                            "Completed",
                            "AfterWork",
                            {
                              SessionId: sessionid,
                              Direction: handlingType + direction,
                            },
                            function (err, result, obj) {
                              if (err) {
                                logger.error(
                                  "AddResourceStatusChangeInfo Failed.",
                                  err
                                );
                              } else {
                                logger.info(
                                  "AddResourceStatusChangeInfo Success.",
                                  obj
                                );
                              }
                            }
                          );
                        }
                      );
                    }
                    lock.unlock().catch(function (err) {
                      logger.error(err);
                    });
                    callback(err, reply);
                  }
                );
              } else if (tempObj.State === "AfterWork") {
                lock.unlock().catch(function (err) {
                  logger.error(err);
                });
                callback(null, "Slot_in_Afterwork_State");
              } else {
                lock.unlock().catch(function (err) {
                  logger.error(err);
                });
                callback(new Error("Slot in Invalid State"), null);
              }
            });
          } else {
            lock.unlock().catch(function (err) {
              logger.error(err);
            });
            callback(new Error("Update Redis tags failed"), null);
          }
        });
      }
    });
  });
};

var UpdateSlotStateReserved = function (
  logKey,
  company,
  tenant,
  businessUnit,
  handlingType,
  resourceid,
  slotid,
  sessionid,
  maxReservedTime,
  maxAfterWorkTime,
  maxFreezeTime,
  maxRejectCount,
  otherInfo,
  callback
) {
  logger.info(
    "%s ************************* Start UpdateSlotStateReserved *************************",
    logKey
  );

  var slotInfokey = util.format(
    "CSlotInfo:%s:%s:%s:%s:%s",
    company,
    tenant,
    resourceid,
    handlingType,
    slotid
  );
  var redLokKey = util.format("lockM:%s", slotInfokey);

  redisHandler.RLock.lock(redLokKey, 500).then(function (lock) {
    redisHandler.GetObj_V(logKey, slotInfokey, function (err, obj, vid) {
      if (err) {
        logger.error(err);
        lock.unlock().catch(function (err) {
          logger.error(err);
        });
        callback(err, false);
      } else {
        var tagMetaKey = util.format("tagMeta:%s", slotInfokey);
        redisHandler.GetObj(logKey, tagMetaKey, function (err, ceTags) {
          if (err) {
            lock.unlock().catch(function (err) {
              logger.error(err);
            });
            callback(err, null, null);
          }
          if (ceTags) {
            commonMethods.GetSortedCompanyTagArray(ceTags, function (
              companyTags
            ) {
              var date = new Date();
              var tempObj = JSON.parse(obj);
              var tempObjCopy = deepcopy(tempObj);
              tempObj.State = "Reserved";
              tempObj.StateChangeTime = date.toISOString();
              tempObj.HandlingRequest = sessionid;
              tempObj.LastReservedTime = date.toISOString();
              tempObj.BusinessUnit = businessUnit;
              tempObj.OtherInfo = otherInfo;
              if (maxReservedTime) tempObj.MaxReservedTime = maxReservedTime;
              if (maxAfterWorkTime) tempObj.MaxAfterWorkTime = maxAfterWorkTime;
              if (maxFreezeTime) tempObj.MaxFreezeTime = maxFreezeTime;
              var tags = [
                "tenant_" + tempObj.Tenant,
                "handlingType_" + tempObj.HandlingType,
                "state_" + tempObj.State,
                "resourceid_" + tempObj.ResourceId,
                "slotid_" + tempObj.SlotId,
                "handlingrequest_" + tempObj.HandlingRequest,
                "objtype_CSlotInfo",
              ];
              var slotInfoTags = companyTags.concat(tags);
              var jsonObj = JSON.stringify(tempObj);
              redisHandler.SetObj_V_T(
                logKey,
                slotInfokey,
                jsonObj,
                slotInfoTags,
                vid,
                function (err, reply, vid) {
                  logger.info(
                    "%s Finished UpdateSlotStateReserved. Result: %s",
                    logKey,
                    reply
                  );
                  if (err != null) {
                    logger.error(err);
                  } else {
                    UpdateLastConnectedTime(
                      logKey,
                      tempObj.Company,
                      tempObj.Tenant,
                      tempObj.HandlingType,
                      resourceid,
                      "reserved",
                      maxRejectCount,
                      function () {}
                    );

                    var duration = moment(tempObj.StateChangeTime).diff(
                      moment(tempObjCopy.StateChangeTime),
                      "seconds"
                    );
                    var internalAccessToken = util.format(
                      "%s:%s",
                      tenant,
                      company
                    );
                    resourceService.AddResourceStatusChangeInfo(
                      internalAccessToken,
                      tempObj.BusinessUnit,
                      tempObj.ResourceId,
                      "SloatStatus",
                      tempObj.State,
                      otherInfo,
                      {
                        SessionId: sessionid,
                        Direction: "",
                      },
                      function (err, result, obj) {
                        if (err) {
                          logger.error(
                            "AddResourceStatusChangeInfo Failed.",
                            err
                          );
                        } else {
                          logger.info(
                            "AddResourceStatusChangeInfo Success.",
                            obj
                          );
                          resourceService.AddResourceStatusDurationInfo(
                            internalAccessToken,
                            tempObj.BusinessUnit,
                            tempObj.ResourceId,
                            "SloatStatus",
                            tempObjCopy.State,
                            "",
                            tempObjCopy.OtherInfo,
                            tempObjCopy.HandlingRequest,
                            duration,
                            function () {
                              if (err) {
                                logger.error(
                                  "AddResourceStatusDurationInfo Failed.",
                                  err
                                );
                              } else {
                                logger.info(
                                  "AddResourceStatusDurationInfo Success.",
                                  obj
                                );
                              }
                            }
                          );
                        }
                      }
                    );
                  }
                  lock.unlock().catch(function (err) {
                    logger.error(err);
                  });
                  callback(err, reply);
                }
              );
            });
          } else {
            lock.unlock().catch(function (err) {
              logger.error(err);
            });
            callback(new Error("Update Redis tags failed"), null, null);
          }
        });
      }
    });
  });
};

var UpdateSlotStateConnected = function (
  logKey,
  company,
  tenant,
  handlingType,
  resourceid,
  slotid,
  sessionid,
  otherInfo,
  direction,
  callback
) {
  logger.info(
    "%s ************************* Start UpdateSlotStateConnected *************************",
    logKey
  );

  var slotInfokey = util.format(
    "CSlotInfo:%s:%s:%s:%s:%s",
    company,
    tenant,
    resourceid,
    handlingType,
    slotid
  );
  var redLokKey = util.format("lockM:%s", slotInfokey);

  redisHandler.RLock.lock(redLokKey, 500).then(function (lock) {
    redisHandler.GetObj_V(logKey, slotInfokey, function (err, obj, vid) {
      if (err) {
        logger.error(err);
        lock.unlock().catch(function (err) {
          logger.error(err);
        });
        callback(err, false);
      } else {
        var tagMetaKey = util.format("tagMeta:%s", slotInfokey);
        redisHandler.GetObj(logKey, tagMetaKey, function (err, ceTags) {
          if (err) {
            lock.unlock().catch(function (err) {
              logger.error(err);
            });
            callback(err, null, null);
          }
          if (ceTags) {
            commonMethods.GetSortedCompanyTagArray(ceTags, function (
              companyTags
            ) {
              var date = new Date();
              var tempObj = JSON.parse(obj);
              var tempObjCopy = deepcopy(tempObj);
              tempObj.State = "Connected";
              tempObj.StateChangeTime = date.toISOString();
              tempObj.HandlingRequest = sessionid;
              tempObj.OtherInfo = otherInfo;
              var tags = [
                "tenant_" + tempObj.Tenant,
                "handlingType_" + tempObj.HandlingType,
                "state_" + tempObj.State,
                "resourceid_" + tempObj.ResourceId,
                "slotid_" + tempObj.SlotId,
                "handlingrequest_" + tempObj.HandlingRequest,
                "objtype_CSlotInfo",
              ];
              var slotInfoTags = companyTags.concat(tags);
              var jsonObj = JSON.stringify(tempObj);
              redisHandler.SetObj_V_T(
                logKey,
                slotInfokey,
                jsonObj,
                slotInfoTags,
                vid,
                function (err, reply, vid) {
                  logger.info(
                    "%s Finished UpdateSlotStateConnected. Result: %s",
                    logKey,
                    reply
                  );
                  if (err != null) {
                    logger.error(err);
                  } else {
                    UpdateLastConnectedTime(
                      logKey,
                      tempObj.Company,
                      tempObj.Tenant,
                      tempObj.HandlingType,
                      resourceid,
                      "connected",
                      function () {}
                    );
                    SetProductivityData(
                      logKey,
                      company,
                      tenant,
                      tempObj.BusinessUnit,
                      resourceid,
                      "Connected"
                    );
                    var internalAccessToken = util.format(
                      "%s:%s",
                      tenant,
                      company
                    );
                    var duration = moment(tempObj.StateChangeTime).diff(
                      moment(tempObjCopy.StateChangeTime),
                      "seconds"
                    );
                    if (otherInfo == "" || otherInfo == null) {
                      otherInfo = "Connected";
                    }
                    resourceService.AddResourceStatusChangeInfo(
                      internalAccessToken,
                      tempObj.BusinessUnit,
                      tempObj.ResourceId,
                      "SloatStatus",
                      tempObj.State,
                      handlingType,
                      {
                        SessionId: sessionid,
                        Direction: direction,
                      },
                      function (err, result, obj) {
                        if (err) {
                          logger.error(
                            "AddResourceStatusChangeInfo Failed.",
                            err
                          );
                        } else {
                          logger.info(
                            "AddResourceStatusChangeInfo Success.",
                            obj
                          );
                          resourceService.AddResourceStatusDurationInfo(
                            internalAccessToken,
                            tempObj.BusinessUnit,
                            tempObj.ResourceId,
                            "SloatStatus",
                            tempObjCopy.State,
                            "",
                            tempObjCopy.OtherInfo,
                            tempObjCopy.HandlingRequest,
                            duration,
                            function () {
                              if (err) {
                                logger.error(
                                  "AddResourceStatusDurationInfo Failed.",
                                  err
                                );
                              } else {
                                logger.info(
                                  "AddResourceStatusDurationInfo Success.",
                                  obj
                                );
                              }
                            }
                          );
                        }
                      }
                    );
                  }
                  lock.unlock().catch(function (err) {
                    logger.error(err);
                  });
                  callback(err, reply);
                }
              );
            });
          } else {
            lock.unlock().catch(function (err) {
              logger.error(err);
            });
            callback(new Error("Update Redis tags failed"), null, null);
          }
        });
      }
    });
  });
};


var addAcwProcessingKey = function(logKey, company, tenant, resourceId, sessionid){

  var slotInfokey = util.format(
    "AcwTimeoutKey:%s:%s:%s",
    company,
    tenant,
    resourceId,
  );

  var statusJson = {
    status : true,
    sessionid : sessionid
  }

  var slotInfoTags1 = [
    "company_" + company,
    "tenant_" + tenant,
    "resourceid_" + resourceId,
  ];
  
  var jsonSlotObj = JSON.stringify(statusJson)
 
  redisHandler.AddObj_V_T(
    logKey,
    slotInfokey,
    jsonSlotObj,
    slotInfoTags1,
    function (err, reply, vid) {
      if (err) {
        logger.error(err);
      }
    }
  );

}


var UpdateSlotStateCompleted = function (
  logKey,
  company,
  tenant,
  handlingType,
  resourceid,
  slotid,
  sessionid,
  otherInfo,
  direction,
  callback
) {
  UpdateSlotStateAfterWork(
    logKey,
    company,
    tenant,
    handlingType,
    resourceid,
    slotid,
    sessionid,
    "",
    "",
    direction,
    function (err, reply) {
      logger.info(reply);

      if (err) {
        logger.info(
          "******************Update Slot State 'AfreWork' Failed, Forcefully Put in Resource to Available State"
        );
        UpdateSlotStateAvailable(
          logKey,
          company,
          tenant,
          handlingType,
          resourceid,
          slotid,
          "",
          "AfterWork",
          "Available",
          function (err, result) {}
        );
      } else if (reply === "Slot_in_Afterwork_State") {
        logger.info(
          "******************Update Slot State 'AfreWork', Slot already in Afterwork State"
        );
      } else if (IsManualAcwEndOnly(handlingType)) {
        logger.info(
          "%s AfterWorkStart: CALL slot - waiting for agent to end ACW (fallback timer started)",
          logKey
        );
        StartManualAcwFallback(
          logKey,
          company,
          tenant,
          handlingType,
          resourceid,
          slotid,
          sessionid
        );
      } else {
        var slotInfokey = util.format(
          "CSlotInfo:%s:%s:%s:%s:%s",
          company,
          tenant,
          resourceid,
          handlingType,
          slotid
        );
        logger.info("AfterWorkStart: " + Date.now());
        redisHandler.GetObj(logKey, slotInfokey, function (err, slotObjStr) {
          logger.info("GetObjSuccess: " + slotInfokey);
          var timeOut = 10000;
          if (err) {

            addAcwProcessingKey(logKey, company, tenant, resourceid, sessionid);

            setTimeout(function () {

              logger.info("Check Time out Started");
              var slotInfokey = util.format(
                "AcwTimeoutKey:%s:%s:%s",
                company,
                tenant,
                resourceid,
              );


              redisHandler.GetObj(logKey, slotInfokey, function (err, record) {
                // if (record) {
                  var tempObj = JSON.parse(record);
                  if (record && tempObj.sessionid == sessionid) {
                  logger.info("AfterWorkEnd: " + Date.now());
                  UpdateSlotStateAvailable(
                    logKey,
                    company,
                    tenant,
                    handlingType,
                    resourceid,
                    slotid,
                    "",
                    "AfterWork",
                    "Completed",
                    function (err, result) {}
                  );
                  redisHandler.RemoveObj(logKey, slotInfokey, function (err, result) {
                    callback(err, result);
                  })
                }
              });
            }, timeOut);

          } else {

            if (slotObjStr) {
              var slotObj = JSON.parse(slotObjStr);
              logger.info("MaxAfterWorkTime: " + slotObj.MaxAfterWorkTime);
              var awTime = 10;
              if (slotObj.MaxAfterWorkTime) {
                awTime = parseInt(slotObj.MaxAfterWorkTime);
                logger.info("MaxAfterWorkTime_converte: " + awTime);
                if (awTime === 0) {
                  awTime = 10;
                }
              }


              timeOut = awTime * 1000;
              logger.info("New timeout: " + timeOut);
              addAcwProcessingKey(logKey, company, tenant, resourceid, sessionid);

              setTimeout(function () {
              logger.info("Check Time out Started");
              try {
                
                var slotInfokey = util.format(
                  "AcwTimeoutKey:%s:%s:%s",
                  company,
                  tenant,
                  resourceid,
                );

                logger.info(slotInfokey);

                redisHandler.GetObj(logKey, slotInfokey, function (err, record) {
                  logger.info(record)
                  var tempObj = JSON.parse(record);
                  if (record && tempObj.sessionid == sessionid) {
                    logger.info("AfterWorkEnd: " + Date.now());
                    UpdateSlotStateAvailable(
                      logKey,
                      company,
                      tenant,
                      handlingType,
                      resourceid,
                      slotid,
                      "",
                      "AfterWork",
                      "Completed",
                      function (err, result) {}
                    );
                    redisHandler.RemoveObj(logKey, slotInfokey, function (err, result) {
                      callback(err, result);
                    })
                  }
                });

              } catch (error) {
                logger.error(error);
              }

              }, timeOut);


            } else {
              addAcwProcessingKey(logKey, company, tenant, resourceid, sessionid);
              setTimeout(function () {
              logger.info("Check Time out Started");
                var slotInfokey = util.format(
                  "AcwTimeoutKey:%s:%s:%s",
                  company,
                  tenant,
                  resourceid,
                );

                redisHandler.GetObj(logKey, slotInfokey, function (err, record) {
                  // if (record) {
                    var tempObj = JSON.parse(record);
                    if (record && tempObj.sessionid == sessionid) {
                    logger.info("AfterWorkEnd: " + Date.now());
                    UpdateSlotStateAvailable(
                      logKey,
                      company,
                      tenant,
                      handlingType,
                      resourceid,
                      slotid,
                      "",
                      "AfterWork",
                      "Completed",
                      function (err, result) {}
                    );
                    redisHandler.RemoveObj(logKey, slotInfokey, function (err, result) {
                      callback(err, result);
                    })
                  }
                });
              }, timeOut);
            }
          }
        });
      }

      callback(null, "OK");
    }
  );
};

var SetSlotStateFreeze = function (
  logKey,
  company,
  tenant,
  handlingType,
  resourceid,
  slotid,
  reason,
  otherInfo,
  callback
) {
  logger.info(
    "%s ************************* Start SetSlotStateFreeze *************************",
    logKey
  );

  var slotInfokey = util.format(
    "CSlotInfo:%s:%s:%s:%s:%s",
    company,
    tenant,
    resourceid,
    handlingType,
    slotid
  );
  var redLokKey = util.format("lockM:%s", slotInfokey);

  redisHandler.RLock.lock(redLokKey, 500).then(function (lock) {
    redisHandler.GetObj_V(logKey, slotInfokey, function (err, obj, vid) {
      if (err) {
        logger.error(err);
        lock.unlock().catch(function (err) {
          logger.error(err);
        });
        callback(err, false);
      } else {
        var tempObj = JSON.parse(obj);
        if (tempObj.State === "AfterWork") {
          var tagMetaKey = util.format("tagMeta:%s", slotInfokey);
          redisHandler.GetObj(logKey, tagMetaKey, function (err, ceTags) {
            if (err) {
              lock.unlock().catch(function (err) {
                logger.error(err);
              });
              callback(err, null, null);
            }
            if (ceTags) {
              commonMethods.GetSortedCompanyTagArray(ceTags, function (
                companyTags
              ) {
                tempObj.FreezeAfterWorkTime = true;
                // Used by the ACW fallback to switch after MaxFreezeTime.
                tempObj.FreezeStartTime = new Date().toISOString();

                var tags = [
                  "tenant_" + tempObj.Tenant,
                  "handlingType_" + tempObj.HandlingType,
                  "state_" + tempObj.State,
                  "resourceid_" + tempObj.ResourceId,
                  "slotid_" + tempObj.SlotId,
                  "handlingrequest_" + tempObj.HandlingRequest,
                  "objtype_CSlotInfo",
                ];
                var slotInfoTags = companyTags.concat(tags);
                var jsonObj = JSON.stringify(tempObj);
                redisHandler.SetObj_V_T(
                  logKey,
                  slotInfokey,
                  jsonObj,
                  slotInfoTags,
                  vid,
                  function (err, reply, vid) {
                    logger.info(
                      "%s Finished SetSlotStateFreeze. Result: %s",
                      logKey,
                      reply
                    );
                    if (err != null) {
                      logger.error(err);
                    }
                    try {
                      scheduleWorkerHandler.startFreeze(
                        company,
                        tenant,
                        resourceid,
                        resourceid,
                        tempObj.MaxFreezeTime,
                        tempObj.HandlingRequest,
                        logKey
                      );
                    } catch (ex) {
                      logger.info("scheduleWorkerHandler.startFreeze :: " + ex);
                    }
                    lock.unlock().catch(function (err) {
                      logger.error(err);
                    });
                    callback(err, reply);
                  }
                );
              });
            } else {
              lock.unlock().catch(function (err) {
                logger.error(err);
              });
              callback(new Error("Update Redis tags failed"), null, null);
            }
          });
        } else {
          lock.unlock().catch(function (err) {
            logger.error(err);
          });
          callback(
            new Error("Cannot Freeze, Resource not in AfterWork State"),
            null
          );
        }
      }
    });
  });
};

var UpdateSlotStateBySessionId = function (
  logKey,
  company,
  tenant,
  handlingType,
  resourceid,
  sessionid,
  state,
  reason,
  otherInfo,
  direction,
  callback
) {
  var slotInfoTags = [];

  if (
    (direction === "outbound" || direction === "inbound_internal") &&
    (state.toLowerCase() === "reserved" || state.toLowerCase() === "connected")
  ) {
    slotInfoTags = [
      "company_" + company,
      "tenant_" + tenant,
      "handlingType_" + handlingType,
      "resourceid_" + resourceid,
    ];

    SearchCSlotByTags(logKey, slotInfoTags, function (err, cslots) {
      if (err) {
        logger.error(err);
        callback(err, null);
      } else {
        if (cslots != null && cslots.length > 0) {
          var selectedSlot = undefined;

          if (cslots.length === 1 && direction === "outbound") {
            selectedSlot = cslots[0].Obj;
          } else {
            var reservedSlots = [];
            var afterWorkSlots = [];
            var connectedSlots = [];
            for (var i = 0; i < cslots.length; i++) {
              var cs = cslots[i].Obj;
              if (direction === "outbound") {
                if (cs.State === "Available") {
                  selectedSlot = cs;
                  break;
                } else {
                  switch (cs.State) {
                    case "Reserved":
                      reservedSlots.push(cs);
                      break;
                    case "AfterWork":
                      afterWorkSlots.push(cs);
                      break;
                    // case "Connected":
                    //     connectedSlots.push(cs);
                    //     break;
                    default:
                      break;
                  }
                }
              } else {
                if (cs.State === "Available") {
                  selectedSlot = cs;
                  break;
                }
              }
            }

            if (!selectedSlot) {
              if (afterWorkSlots.length > 0) {
                selectedSlot = afterWorkSlots[0];
              } else if (reservedSlots.length > 0) {
                selectedSlot = reservedSlots[0];
              } else if (connectedSlots.length > 0) {
                selectedSlot = connectedSlots[0];
              }
            }
          }

          if (selectedSlot) {
            if (state.toLowerCase() === "connected") {
              UpdateSlotStateConnected(
                logKey,
                selectedSlot.Company,
                selectedSlot.Tenant,
                selectedSlot.HandlingType,
                selectedSlot.ResourceId,
                selectedSlot.SlotId,
                sessionid,
                otherInfo,
                direction,
                function (err, result) {
                  callback(err, result);
                }
              );
            } else if (
              state.toLowerCase() === "reserved" &&
              selectedSlot.State !== "Connected"
            ) {
              UpdateSlotStateReserved(
                logKey,
                selectedSlot.Company,
                selectedSlot.Tenant,
                selectedSlot.BusinessUnit,
                selectedSlot.HandlingType,
                selectedSlot.ResourceId,
                selectedSlot.SlotId,
                sessionid,
                null,
                null,
                null,
                null,
                otherInfo,
                function (err, result) {
                  callback(err, result);
                }
              );
            } else {
              callback(
                new Error("Invalid outbound status change request"),
                undefined
              );
            }
          } else {
            callback(new Error("No Resource CSlot found"), undefined);
          }
        } else {
          callback(new Error("No Resource CSlot found"), undefined);
        }
      }
    });
  } else {
    if (resourceid == "") {
      slotInfoTags = [
        "company_" + company,
        "tenant_" + tenant,
        "handlingType_" + handlingType,
        "handlingrequest_" + sessionid,
      ];
    } else {
      slotInfoTags = [
        "company_" + company,
        "tenant_" + tenant,
        "handlingType_" + handlingType,
        "resourceid_" + resourceid,
        "handlingrequest_" + sessionid,
      ];
    }

    SearchCSlotByTags(logKey, slotInfoTags, function (err, cslots) {
      if (err) {
        logger.error(err);
        callback(err, null);
      } else {
        if (state == "Reject") {
          UpdateRejectCount(
            logKey,
            company,
            tenant,
            handlingType,
            resourceid,
            sessionid,
            reason,
            function (err, result, vid) {
              //callback(err, result);
            }
          );
          //var pubMessage = util.format("EVENT:%s:%s:%s:%s:%s:%s:%s:%s:YYYY", tenant, company, "ARDS", "REQUEST", "REJECT", reason, resourceid, sessionid);
          var eventTime = new Date().toISOString();
          var tenantInt = parseInt(tenant);
          var companyInt = parseInt(company);
          var businessUnit =
            cslots && cslots.length > 0 && cslots[0] && cslots[0].Obj
              ? cslots[0].Obj.BusinessUnit
              : "default";
          dashboardEventHandler.PublishEvent(
            logKey,
            tenantInt,
            companyInt,
            businessUnit,
            "ARDS",
            "REQUEST",
            "REJECT",
            reason,
            resourceid,
            sessionid,
            eventTime
          );
        }
        if (cslots && cslots.length > 0) {
          for (var i in cslots) {
            var cs = cslots[i].Obj;
            if (cs.HandlingRequest == sessionid) {
              switch (state) {
                case "Reject":
                  UpdateSlotStateCompleted(
                    logKey,
                    cs.Company,
                    cs.Tenant,
                    cs.HandlingType,
                    cs.ResourceId,
                    cs.SlotId,
                    sessionid,
                    otherInfo,
                    direction,
                    function (err, result) {
                      callback(err, result);
                    }
                  );
                  break;

                case "Available":
                  // "ACW ENDS" / "End ACW by Agent" are the only requests
                  // allowed to move a CALL slot out of AfterWork.
                  var isManualAcwEnd = IsManualAcwEndReason(reason);
                  if (isManualAcwEnd) otherInfo = "AfterWork";
                  try {

                    var slotInfokey = util.format(
                      "AcwTimeoutKey:%s:%s:%s",
                      cs.Company,
                      cs.Tenant,
                      cs.ResourceId,
                    );

                    redisHandler.GetObj(logKey, slotInfokey, function (err, record) {
                      // if (record) {
                        logger.info("End ACW by Agent")
                        logger.info(sessionid);
                        logger.info(record);
                        var tempObj = record ? JSON.parse(record) : null;
                        if (tempObj && tempObj.sessionid == sessionid) {
                        // Do not call callback here: UpdateSlotStateAvailable
                        // below sends the response (avoids a double response).
                        redisHandler.RemoveObj(logKey, slotInfokey, function (err, result) {
                          if (err) logger.error(err);
                        });

                      }

                    });

                    //  addAcwProcessingKey(logKey, cs.Company, cs.Tenant, cs.ResourceId);
                    
                  } catch (error) {
                    logger.error("Acw add key faild:: " + error);
                  }

                  UpdateSlotStateAvailable(
                    logKey,
                    cs.Company,
                    cs.Tenant,
                    cs.HandlingType,
                    cs.ResourceId,
                    cs.SlotId,
                    reason,
                    otherInfo,
                    isManualAcwEnd ? MANUAL_ACW_END_CALLING_PARTY : "Available",
                    function (err, result) {
                      callback(err, result);
                    }
                  );
                  break;

                case "Connected":
                  UpdateSlotStateConnected(
                    logKey,
                    cs.Company,
                    cs.Tenant,
                    cs.HandlingType,
                    cs.ResourceId,
                    cs.SlotId,
                    sessionid,
                    otherInfo,
                    direction,
                    function (err, result) {
                      callback(err, result);
                    }
                  );
                  break;

                case "Completed":
                  UpdateSlotStateCompleted(
                    logKey,
                    cs.Company,
                    cs.Tenant,
                    cs.HandlingType,
                    cs.ResourceId,
                    cs.SlotId,
                    sessionid,
                    otherInfo,
                    direction,
                    function (err, result) {
                      callback(err, result);
                    }
                  );
                  break;

                case "Freeze":
                  SetSlotStateFreeze(
                    logKey,
                    cs.Company,
                    cs.Tenant,
                    cs.HandlingType,
                    cs.ResourceId,
                    cs.SlotId,
                    reason,
                    otherInfo,
                    function (err, result) {
                      callback(err, result);
                    }
                  );
                  break;

                case "endFreeze":
                  UpdateSlotStateAvailable(
                    logKey,
                    cs.Company,
                    cs.Tenant,
                    cs.HandlingType,
                    cs.ResourceId,
                    cs.SlotId,
                    "",
                    "AfterWork",
                    "endFreeze",
                    function (err, result) {
                      callback(err, result);
                    }
                  );
                  break;

                default:
                  callback(err, "Invalid Request");
              }
              break;
            }
          }
        } else {
          callback(
            new Error(
              "No Reserved Resource CSlot found for sessionId: " + sessionid
            ),
            undefined
          );
        }
      }
    });
  }
};

var SearchCSlotByTags = function (logKey, tags, callback) {
  logger.info(
    "%s ************************* Start SearchCSlotByTags *************************",
    logKey
  );

  if (Array.isArray(tags)) {
    tags.push("objtype_CSlotInfo");
    redisHandler.SearchObj_V_T(logKey, tags, function (err, result) {
      logger.info("%s Finished SearchCSlotByTags. Result: %s", logKey, result);
      callback(err, result);
    });
  } else {
    var e = new Error();
    e.message = "tags must be a string array";
    logger.info(
      "%s Finished SearchCSlotByTags. Result: %s",
      logKey,
      "tags must be a string array"
    );
    callback(e, null);
  }
};

var SearchConcurrencyInfoByTags = function (logKey, tags, callback) {
  logger.info(
    "%s ************************* Start SearchConcurrencyInfoByTags *************************",
    logKey
  );

  if (Array.isArray(tags)) {
    tags.push("objtype_ConcurrencyInfo");
    redisHandler.SearchObj_V_T(tags, function (err, result) {
      logger.info(
        "%s Finished SearchConcurrencyInfoByTags. Result: %s",
        logKey,
        result
      );
      callback(err, result);
    });
  } else {
    var e = new Error();
    e.message = "tags must be a string array";
    logger.info(
      "%s Finished SearchConcurrencyInfoByTags. Result: %s",
      logKey,
      "tags must be a string array"
    );
    callback(e, null);
  }
};

var DoResourceSelection = function (
  company,
  tenant,
  resourceCount,
  sessionId,
  serverType,
  requestType,
  selectionAlgo,
  handlingAlgo,
  otherInfo,
  callback
) {
  var rUrl = util.format("http://%s", config.Services.routingServiceHost);

  if (
    config.Services.dynamicPort ||
    validator.isIP(config.Services.routingServiceHost)
  ) {
    rUrl = util.format(
      "http://%s:%s",
      config.Services.routingServiceHost,
      config.Services.routingServicePort
    );
  }
  var params = util.format(
    "/resourceselection/getresource/%d/%d/%d/%s/%s/%s/%s/%s/%s",
    company,
    tenant,
    resourceCount,
    sessionId,
    serverType,
    requestType,
    selectionAlgo,
    handlingAlgo,
    otherInfo
  );
  restClientHandler.PickResource(rUrl, params, function (err, res, obj) {
    callback(err, res, obj);
  });
};

module.exports.AddResource = AddResource;
module.exports.SetResource = SetResource;
module.exports.ShareResource = ShareResource;
module.exports.RemoveResource = RemoveResource;
module.exports.RemoveShareResource = RemoveShareResource;
module.exports.GetResource = GetResource;
module.exports.GetResourceState = GetResourceState;
module.exports.GetMyChats = GetMyChats;
module.exports.SearchResourcebyTags = SearchResourcebyTags;

module.exports.UpdateLastConnectedTime = UpdateLastConnectedTime;
module.exports.UpdateSlotStateAvailable = UpdateSlotStateAvailable;
module.exports.UpdateSlotStateReserved = UpdateSlotStateReserved;
module.exports.UpdateSlotStateConnected = UpdateSlotStateConnected;
module.exports.UpdateSlotStateBySessionId = UpdateSlotStateBySessionId;
module.exports.SearchCSlotByTags = SearchCSlotByTags;
module.exports.SearchConcurrencyInfoByTags = SearchConcurrencyInfoByTags;

module.exports.DoResourceSelection = DoResourceSelection;
