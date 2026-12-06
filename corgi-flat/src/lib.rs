//! Harnesses for corgi's flat evaluator (`corgi::flat`): checks and measurements against corgi's
//! own evaluator, and [`shadow`], which runs the flat evaluator beside corgi's inside a host and
//! compares every call. `README.md` says what each binary does.

pub mod shadow;
