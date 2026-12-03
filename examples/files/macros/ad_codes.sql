-- /*************************************************************************
-- * Copyright 2026 Karthick Jaganathan
-- *
-- * Licensed under the Apache License, Version 2.0 (the "License");
-- * you may not use this file except in compliance with the License.
-- * You may obtain a copy of the License at
-- *
-- * https://www.apache.org/licenses/LICENSE-2.0
-- *
-- * Unless required by applicable law or agreed to in writing, software
-- * distributed under the License is distributed on an "AS IS" BASIS,
-- * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- * See the License for the specific language governing permissions and
-- * limitations under the License.
-- **************************************************************************/

-- The business's own codes for each network's values, shared by every job that lists this file under `macros:`.
-- One MAP per network: a key written twice fails the step ("Map keys must be unique"), a new network is one more
-- entry.

-- our status: live, paused or ended; a status without a code fails the step, naming it
CREATE MACRO status_code(network, status) AS coalesce(
  MAP {
    'google_ads':    MAP {'ENABLED': 'live', 'PAUSED': 'paused', 'REMOVED': 'ended'},
    'meta_ads':      MAP {'ACTIVE': 'live', 'PAUSED': 'paused', 'DELETED': 'ended', 'ARCHIVED': 'ended'},
    'microsoft_ads': MAP {'Active': 'live', 'Paused': 'paused', 'BudgetPaused': 'paused', 'Deleted': 'ended'}
  }[network][status],
  CASE WHEN status IS NOT NULL THEN error(format('status_code: no code for {} ({})', status, network)) END);

-- our channel: search, display, video, shopping or pmax; every meta_ads campaign is social; anything else is other
CREATE MACRO channel_code(network, channel_type) AS CASE network
  WHEN 'meta_ads' THEN 'social'
  ELSE coalesce(MAP {
    'google_ads':    MAP {'SEARCH': 'search', 'DISPLAY': 'display', 'VIDEO': 'video', 'SHOPPING': 'shopping',
                          'PERFORMANCE_MAX': 'pmax'},
    'microsoft_ads': MAP {'Search': 'search', 'Audience': 'display', 'Shopping': 'shopping',
                          'PerformanceMax': 'pmax'}
  }[network][channel_type], 'other') END;

-- our bid strategy: manual_cpc, tcpa, troas, max_conv or max_value; anything else is other
CREATE MACRO bid_strategy_code(network, strategy) AS coalesce(
  MAP {
    'google_ads':    MAP {'MANUAL_CPC': 'manual_cpc', 'TARGET_CPA': 'tcpa', 'TARGET_ROAS': 'troas',
                          'MAXIMIZE_CONVERSIONS': 'max_conv', 'MAXIMIZE_CONVERSION_VALUE': 'max_value'},
    'meta_ads':      MAP {'LOWEST_COST_WITH_BID_CAP': 'manual_cpc', 'COST_CAP': 'tcpa',
                          'LOWEST_COST_WITHOUT_CAP': 'max_conv'},
    'microsoft_ads': MAP {'ManualCpc': 'manual_cpc', 'TargetCpa': 'tcpa', 'TargetRoas': 'troas',
                          'MaxConversions': 'max_conv'}
  }[network][strategy], 'other');
