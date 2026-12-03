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

-- The macros of the google_ads source: source.yaml lists this file under `macros:`, and every stream's steps call
-- them by name.

-- a campaign's, ad group's or criterion's status (ENABLED, PAUSED, REMOVED) as active, paused or removed (else NULL)
CREATE MACRO status_name(status) AS MAP {'ENABLED': 'active', 'PAUSED': 'paused', 'REMOVED': 'removed'}[status];

-- an amount in micros (millionths of the account's currency) in the currency, to the cent
CREATE MACRO from_micros(micros) AS round(micros::BIGINT * 0.000001, 2);
