// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Python bindings from [PyO3](https://pyo3.rs).

pub mod config;
pub mod sizing;

use nautilus_common::msgbus::{self, MessagingSwitchboard};
use nautilus_core::python::to_pyruntime_err;
use nautilus_model::enums::TradingState;
use pyo3::prelude::*;

/// Sets the trading state of the risk engine running on this thread.
///
/// Call it from an actor or strategy, or from the thread that runs the engine. A state the
/// engine is already in changes nothing.
///
/// # Errors
///
/// Returns an error if no risk engine runs on this thread.
#[pyo3_stub_gen::derive::gen_stub_pyfunction(module = "nautilus_trader.risk")]
#[pyfunction]
#[pyo3(name = "set_trading_state")]
fn py_set_trading_state(state: TradingState) -> PyResult<()> {
    let endpoint = MessagingSwitchboard::risk_engine_set_trading_state();
    let registered = msgbus::get_message_bus()
        .borrow_mut()
        .get_endpoint(endpoint)
        .is_some();
    if !registered {
        return Err(to_pyruntime_err("No risk engine runs on this thread"));
    }

    msgbus::send_any_value(endpoint, &state);
    Ok(())
}

/// Exposed through `nautilus_trader.risk`.
///
/// # Errors
///
/// Returns an error if registering any module components fails.
#[pymodule]
pub fn risk(_: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<crate::engine::config::RiskEngineConfig>()?;
    m.add_class::<crate::python::sizing::PositionSizer>()?;
    m.add_class::<crate::python::sizing::FixedRiskSizer>()?;
    m.add_function(wrap_pyfunction!(py_set_trading_state, m)?)?;
    Ok(())
}
